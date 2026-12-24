"""Preconnected Binance order RPC and private account event stream."""
import hmac
import json
import error_log
import threading
import time
from urllib.parse import quote
from uuid import uuid4
from decimal import Decimal

from websockets.protocol import State

from exchange import READ_BACKOFF, ExchangeError, diagnostic

TRADE_URL = "wss://ws-fapi.binance.com/ws-fapi/v1"


class TradeSocket:
    def __init__(self, api, channel="交易"):
        self.channel = channel
        self.api = api
        self.lock = threading.Lock()
        self.ws = None
        self.issue = None
        self.rpc_issue = None
        self.stopped = threading.Event()

    @property
    def ready(self):
        ws = self.ws
        return ws is not None and ws.state is State.OPEN

    @property
    def ping_ms(self):
        ws = self.ws
        return round(ws.latency * 1000) if ws and ws.state is State.OPEN and ws.latency else None

    def maintain(self):
        delay = 2
        while not self.stopped.is_set():
            if not self.ready:
                try:
                    ws = self.api.websocket(TRADE_URL, channel=self.channel, ping_interval=5, open_timeout=5, close_timeout=1)
                    with self.lock:
                        if self.stopped.is_set():
                            ws.close()
                            return
                        self.issue = None
                        self.ws = ws
                        delay = 2
                except Exception as exc:
                    error_log.record("交易/账户 WebSocket 连接",exc)
                    self.issue = diagnostic(exc)
                    self.stopped.wait(delay)
                    delay = min(60, delay * 2)
            self.stopped.wait(.25)

    def request(self, method, fields):
        if not method.startswith("order."):
            READ_BACKOFF.check()
        if method.startswith("userDataStream."):
            return self._send(method, fields)
        attempts = []
        result = self.api.signed_request(lambda: self._send(method, fields, attempts))
        if method=="order.place":
            result["_firstSent"] = attempts[0]
        return result

    def _send(self, method, fields, attempts=None):
        with self.lock:
            if not self.ready:
                raise ValueError("交易 WebSocket 正在连接，本次操作未发送")
            params = dict(fields, apiKey=self.api.key)
            if not method.startswith("userDataStream."):
                params.update(timestamp=self.api.now(), recvWindow=5000)
                payload = "&".join(f"{key}={params[key]}" for key in sorted(params))
                params["signature"] = hmac.digest(self.api.secret.encode(), payload.encode(), "sha256").hex()
            rid = uuid4().hex
            try:
                READ_BACKOFF.count("WS " + method)
                sent = time.monotonic_ns()
                if attempts is not None:
                    attempts.append(sent)
                self.ws.send(json.dumps(dict(id=rid, method=method, params=params)))
                reply = json.loads(self.ws.recv(timeout=5))
                received = time.monotonic_ns()
                if reply["id"] != rid:
                    raise ValueError("响应序号不匹配")
                if reply["status"] != 200:
                    error = reply["error"]
                    retry_at = reply.get("retryAfter") or (error.get("data") or {}).get("retryAfter")
                    retry_seconds = None
                    if isinstance(retry_at, (int, float)) and retry_at >= 10**12:
                        retry_seconds = max(0, round(retry_at / 1000 - time.time()))
                    raise ExchangeError(reply["status"], error["code"], error["msg"], retry_seconds)
                result = reply["result"]
                if method in ("order.place", "order.cancel") and "orderId" not in result:
                    raise ValueError("响应缺少订单号")
                self.rpc_issue = None
                if method == "order.place":
                    result = dict(result, _sent=sent, _received=received)
                return result
            except ExchangeError as exc:
                READ_BACKOFF.observe(exc)
                error_log.record(method,exc)
                self.rpc_issue = diagnostic(exc)
                raise
            except Exception as exc:
                self.issue = diagnostic(exc)
                error_log.record(method,exc)
                ws, self.ws = self.ws, None
                try:
                    ws.close()
                except OSError:
                    pass
                raise ConnectionError("交易 WebSocket 回执不明，请核对委托") from None

    def close(self):
        self.stopped.set()
        with self.lock:
            if self.ws:
                self.ws.close()
                self.ws = None


class UserStream:
    def __init__(self, api, on_event, on_connection):
        self.api = api
        self.on_event = on_event
        self.on_connection = on_connection
        self.stopped = threading.Event()

    def listen_key(self, method="start"):
        return self.api.account_socket.request("userDataStream."+method, {})["listenKey"]

    def run(self):
        delay = 1
        while not self.stopped.is_set():
            try:
                key = self.listen_key()
                url = "wss://fstream.binance.com/private/ws/" + quote(key, safe="")
                with self.api.websocket(url, channel="账户推送", open_timeout=6, close_timeout=1) as ws:
                    self.api.report("账户推送")
                    self.on_connection(True)
                    delay = 1
                    renewal = time.monotonic() + 1800
                    while not self.stopped.is_set():
                        if time.monotonic() >= renewal:
                            if self.listen_key("ping") != key:
                                break
                            renewal = time.monotonic() + 1800
                        try:
                            event = json.loads(ws.recv(timeout=1))
                        except TimeoutError:
                            continue
                        if event.get("e") == "listenKeyExpired":
                            break
                        self.on_event(event)
            except Exception as exc:
                self.api.report("账户推送", exc)
            finally:
                self.on_connection(False)
            self.stopped.wait(delay)
            delay = min(60, delay * 2)


class LivePositions:
    """Project hedge legs and working orders from a REST baseline and absolute WS updates."""
    def __init__(self, symbol):
        self.symbol = symbol
        self.lock = threading.Lock()
        self.connected = False
        self.version = 0
        self.synced = 0
        self.legs = {}
        self.break_even = {}
        self.known_legs = set()
        self.orders = {}
        self.latest_seen = 0
        self.seen = {}
        self.position_time = {}
        self.pending_fills = {}
        self.cancel_gaps = {}

    def connection(self, connected):
        with self.lock:
            self.known_legs.clear()
            self.break_even.clear()
            self.position_time.clear()
            self.pending_fills.clear()
            self.cancel_gaps.clear()
            self.connected = connected
            self.version += 1
            self.synced = 0

    def invalidate(self):
        with self.lock:
            self.version += 1
            self.synced = 0

    def reconcile(self, version, positions, orders):
        with self.lock:
            # An event raced the two REST reads: keep the stream version until next poll.
            if version != self.version or not self.connected:
                return
            self.legs = {p["positionSide"]: (p["positionAmt"], p["entryPrice"]) for p in positions}
            self.break_even = {p["positionSide"]: p.get("breakEvenPrice") for p in positions}
            self.known_legs = {"LONG","SHORT"}
            self.orders = {int(o["orderId"]): o for o in orders}
            self.pending_fills.clear()
            self.cancel_gaps.clear()
            self.version += 1
            self.synced = time.monotonic()

    def canceled(self, order_id, receipt):
        with self.lock:
            self.version += 1
            old = self.orders.pop(order_id,None)
            if old and (old["side"],old["positionSide"]) in (("SELL","LONG"),("BUY","SHORT")):
                final = Decimal(receipt.get("executedQty",old["executedQty"]))
                stamp = int(receipt.get("updateTime") or 0)
                if final>Decimal(old["executedQty"]) and (not stamp or stamp>self.position_time.get(old["positionSide"],0)):
                    self.cancel_gaps[order_id] = (old["positionSide"],stamp,final,Decimal(old["executedQty"]))
            self.seen[order_id] = "terminal"

    def accepted(self, order_id, client, leg, side, qty):
        with self.lock:
            if order_id in self.seen:
                return
            self.version += 1
            self.orders[order_id] = dict(orderId=order_id,clientOrderId=client,positionSide=leg,
                                         side=side,origQty=str(qty),executedQty="0")

    def event(self, event):
        with self.lock:
            if event["e"] == "ACCOUNT_UPDATE":
                for p in event["a"].get("P", []):
                    if p["s"] == self.symbol:
                        self.version += 1
                        leg = p["ps"]
                        stamp = event.get("T",0)
                        if stamp < self.position_time.get(leg,0):
                            continue
                        self.position_time[leg] = stamp
                        self.cancel_gaps = {i:g for i,g in self.cancel_gaps.items() if g[0]!=leg or g[1]>stamp}
                        self.pending_fills = {key:v for key,v in self.pending_fills.items()
                                                    if v[0]!=leg or v[1]>stamp}
                        self.known_legs.add(leg)
                        self.legs[p["ps"]] = (p["pa"], p["ep"])
                        self.break_even[leg] = p.get("bep")
            elif event["e"] == "ORDER_TRADE_UPDATE":
                o = event["o"]
                if o["s"] != self.symbol:
                    return
                self.version += 1
                order_id = int(o["i"])
                if order_id in self.cancel_gaps and o["x"]=="TRADE":
                    leg,stamp,final,seen = self.cancel_gaps[order_id]
                    self.cancel_gaps[order_id] = (leg,stamp,final,max(seen,Decimal(o["z"])))
                terminal = self.seen.get(order_id)=="terminal" or o["X"] not in ("NEW","PARTIALLY_FILLED")
                self.seen[order_id] = "terminal" if terminal else True
                if len(self.seen)>1024:
                    self.seen.pop(next(iter(self.seen)))
                self.latest_seen = max(self.latest_seen, order_id)
                if not terminal:
                    self.orders[order_id] = dict(orderId=order_id, clientOrderId=o["c"],
                        positionSide=o["ps"], side=o["S"], origQty=o["q"], executedQty=o["z"], price=o.get("p","0"))
                else:
                    self.orders.pop(order_id, None)
                # Position and order events can arrive separately on a partial/full close.
                if o["x"] == "TRADE" and o["ps"] in ("LONG","SHORT"):
                    stamp = event.get("T",0)
                    if stamp>self.position_time.get(o["ps"],0) and o.get("l"):
                        opening = (o["S"],o["ps"]) in (("BUY","LONG"),("SELL","SHORT"))
                        size = Decimal(o["l"])
                        self.pending_fills[(order_id,o.get("t",o["z"]))] = (o["ps"],stamp,size if opening else -size,Decimal(o.get("L") or "0"))

    def projected_legs(self):
        legs = {leg:self.legs.get(leg,("0","0")) for leg in self.known_legs}
        for leg,_,delta,price in self.pending_fills.values():
            if leg not in legs:
                continue
            amount,entry = map(Decimal,legs[leg])
            size = max(Decimal(0),abs(amount)+delta)
            if delta>0:
                entry = (abs(amount)*entry+delta*price)/size
            legs[leg] = (str(size if leg=="LONG" else -size),str(entry if size else 0))
        for leg,_,final,seen in self.cancel_gaps.values():
            if leg in legs and final>seen:
                held,entry=legs[leg]
                size=max(Decimal(0),abs(Decimal(held))-(final-seen))
                legs[leg]=(str(size if leg=="LONG" else -size),entry)
        return legs

    def position_sizes(self):
        with self.lock:
            return {leg:value[0] for leg,value in self.projected_legs().items()} if self.connected else {}

    def snapshot(self, *, with_break_even=False):
        with self.lock:
            if not self.connected or not self.synced:
                return None
            data = self.projected_legs(), list(self.orders.values()), self.latest_seen
            if not with_break_even:
                return data
            # Pending fills change the position before its exchange price arrives.
            prices = self.break_even.copy()
            for leg, *_ in self.pending_fills.values():
                prices.pop(leg, None)
            for leg, _, final, seen in self.cancel_gaps.values():
                if final > seen:
                    prices.pop(leg, None)
            return (*data, prices)
