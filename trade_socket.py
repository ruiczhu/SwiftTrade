"""Preconnected Binance order RPC and private account event stream."""
import hmac
import json
import threading
import time
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request
from uuid import uuid4

from websockets.protocol import State

from exchange import BASE, ExchangeError, diagnostic

TRADE_URL = "wss://ws-fapi.binance.com/ws-fapi/v1"


class TradeSocket:
    def __init__(self, api):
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
                    ws = self.api.websocket(TRADE_URL, ping_interval=5, open_timeout=5, close_timeout=1)
                    with self.lock:
                        if self.stopped.is_set():
                            ws.close()
                            return
                        self.issue = None
                        self.ws = ws
                        delay = 2
                except Exception as exc:
                    self.issue = diagnostic(exc)
                    self.stopped.wait(delay)
                    delay = min(60, delay * 2)
            self.stopped.wait(.25)

    def request(self, method, fields):
        return self.api.signed_request(lambda: self._send(method, fields))

    def _send(self, method, fields):
        with self.lock:
            if not self.ready:
                raise ValueError("交易 WebSocket 正在连接，本次操作未发送")
            params = dict(fields, apiKey=self.api.key, timestamp=self.api.now(), recvWindow=5000)
            payload = "&".join(f"{key}={params[key]}" for key in sorted(params))
            params["signature"] = hmac.digest(self.api.secret.encode(), payload.encode(), "sha256").hex()
            rid = uuid4().hex
            try:
                self.ws.send(json.dumps(dict(id=rid, method=method, params=params)))
                reply = json.loads(self.ws.recv(timeout=5))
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
                return result
            except ExchangeError as exc:
                self.rpc_issue = diagnostic(exc)
                raise
            except Exception as exc:
                self.issue = diagnostic(exc)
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

    def listen_key(self):
        request = Request(BASE + "/fapi/v1/listenKey", method="POST",
                          headers={"X-MBX-APIKEY": self.api.key})
        with self.api.open_http(request) as response:
            return json.load(response)["listenKey"]

    def run(self):
        delay = 1
        while not self.stopped.is_set():
            try:
                key = self.listen_key()
                url = "wss://fstream.binance.com/private/ws/" + quote(key, safe="")
                with self.api.websocket(url, open_timeout=6, close_timeout=1) as ws:
                    self.api.report("账户推送")
                    self.on_connection(True)
                    delay = 1
                    renewal = time.monotonic() + 1800
                    while not self.stopped.is_set():
                        if time.monotonic() >= renewal:
                            if self.listen_key() != key:
                                break
                            renewal = time.monotonic() + 1800
                        try:
                            event = json.loads(ws.recv(timeout=1))
                        except TimeoutError:
                            continue
                        if event.get("e") == "listenKeyExpired":
                            break
                        self.on_event(event)
            except HTTPError as exc:
                try:
                    error = json.loads(exc.read())
                except ValueError:
                    error = {}
                self.api.report("账户推送", ExchangeError(exc.code, error.get("code"), error.get("msg", ""), exc.headers.get("Retry-After")))
                if exc.code in (401, 403, 418, 429):
                    retry = exc.headers.get("Retry-After", "")
                    delay = max(delay, int(retry) if retry.isdigit() else 60)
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
        self.orders = {}
        self.latest_seen = 0

    def connection(self, connected):
        with self.lock:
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
            self.orders = {int(o["orderId"]): o for o in orders}
            self.synced = time.monotonic()

    def event(self, event):
        with self.lock:
            if event["e"] == "ACCOUNT_UPDATE":
                for p in event["a"].get("P", []):
                    if p["s"] == self.symbol:
                        self.version += 1
                        self.legs[p["ps"]] = (p["pa"], p["ep"])
            elif event["e"] == "ORDER_TRADE_UPDATE":
                o = event["o"]
                if o["s"] != self.symbol:
                    return
                self.version += 1
                order_id = int(o["i"])
                self.latest_seen = max(self.latest_seen, order_id)
                if o["X"] in ("NEW", "PARTIALLY_FILLED"):
                    self.orders[order_id] = dict(orderId=order_id, clientOrderId=o["c"],
                        positionSide=o["ps"], side=o["S"], origQty=o["q"], executedQty=o["z"])
                else:
                    self.orders.pop(order_id, None)
                # Position and order events can arrive separately on a partial/full close.
                if o["x"] == "TRADE" and (o["S"], o["ps"]) in (("SELL","LONG"), ("BUY","SHORT")):
                    self.synced = 0

    def snapshot(self):
        with self.lock:
            if not self.connected or not self.synced or time.monotonic() - self.synced > 75:
                return None
            return self.legs.copy(), list(self.orders.values()), self.latest_seen
