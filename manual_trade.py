"""本机手动合约交易面板。运行 python manual_trade.py 打开窗口。"""
import fcntl
import json
import re
import secrets
import sqlite3
import subprocess
import threading
import time
from contextlib import nullcontext
from decimal import Decimal as D, InvalidOperation, ROUND_FLOOR
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from uuid import uuid4

import error_log
from exchange import READ_BACKOFF, Binance, ExchangeError, diagnostic
from manual_market import Market
from order_history import DIRECTIONS, OrderHistory
from protection import Protection, positive, rates
from profiles import Profiles, STORE
from trade_socket import TradeSocket, UserStream, LivePositions

SYMBOL = "SOXLUSDT"

ACTIONS = {"q": ("BUY", "LONG"), "w": ("SELL", "SHORT"),
           "a": ("SELL", "LONG"), "s": ("BUY", "SHORT")}
PREFIX = "manual-"

# priceMatch, resting/crossing fee and depth refer to the same selection.
MODES = {"QUEUE": "同向 1", "QUEUE_5": "同向 5", "OPPONENT": "对手 1", "OPPONENT_5": "对手 5", "MARKET": "市价"}


class ManualExchange(Binance):
    def __init__(self, pair=None):
        super().__init__(pair)
        self.config_lock = threading.Lock()
        self.config = None
        self.config_at = 0
        self.trading = TradeSocket(self)
        self.account_socket = TradeSocket(self, "账户查询")
        self.protection = Protection(self) if self.key else None

    catalog_guard = threading.Lock()
    catalog_snapshot = None
    catalog_at = 0

    def exchange_info(self, force=False):
        cls = type(self)
        with cls.catalog_guard:
            path = STORE / "exchange-info.json"
            if cls.catalog_snapshot is None:
                try:
                    cached = json.loads(path.read_text())
                    if isinstance(cached["symbols"],list) and cached["symbols"]:
                        cls.catalog_snapshot, cls.catalog_at = cached, path.stat().st_mtime
                except (OSError, KeyError, TypeError, ValueError):
                    pass
            if force or cls.catalog_snapshot is None or not 0 <= time.time()-cls.catalog_at < 21600:
                data = self.call("/fapi/v1/exchangeInfo")
                cls.catalog_snapshot, cls.catalog_at = data, time.time()
                temp = path.with_suffix("."+uuid4().hex+".tmp")
                try:
                    temp.write_text(json.dumps(data))
                    temp.replace(path)
                except OSError:
                    temp.unlink(missing_ok=True)
            return cls.catalog_snapshot

    def account_config(self):
        with self.config_lock:
            if self.config is None or time.monotonic()-self.config_at >= 900:
                self.config = self.call("/fapi/v1/accountConfig", signed=True)
                self.config_at = time.monotonic()
            return self.config

    def price_tick(self, symbol):
        for s in self.exchange_info()["symbols"]:
            if s["symbol"] == symbol:
                return next(D(f["tickSize"]) for f in s["filters"] if f["filterType"]=="PRICE_FILTER")
        raise ValueError("合约信息缺失，请刷新目录")

    def write(self, method, params):
        return self.trading.request({"POST": "order.place", "DELETE": "order.cancel"}[method], params)

    def cancel(self, symbol, client_id):
        return self.write("DELETE", dict(symbol=symbol, origClientOrderId=client_id))

    def leverage(self, symbol, value):
        return self._request("/fapi/v1/leverage", dict(symbol=symbol, leverage=value),
                             method="POST", signed=True)


def amount(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{0,14}(?:\.[0-9]{1,12})?", value) or not value:
        raise ValueError("请输入十进制数量")
    qty = D(value)
    if qty <= 0:
        raise ValueError("数量必须大于零")
    return qty


def maintenance(notional, tiers):
    tier = next((t for t in tiers if notional <= D(t["notionalCap"])), tiers[-1])
    return max(D(0), notional * D(tier["maintMarginRatio"]) - D(tier["cum"]))


def liquidation(state, leg, qty, price):
    """Estimate the mark price where equity equals maintenance, other marks constant."""
    sign = 1 if leg == "LONG" else -1
    isolated = state["isolated"]
    rows = [p for p in state["positions"] if not isolated or p["positionSide"] == leg]
    balance = (sum(D(p["isolatedWallet"]) for p in rows) + qty * price / state["lev"]
               if isolated else state["crossEquity"] - state["otherMM"])
    balance -= qty * price * state["fee"]

    def excess(mark):
        equity = balance + sign * qty * (mark - price)
        mm = D(0)
        for side in ("LONG", "SHORT"):
            pos = next((p for p in rows if p["positionSide"] == side), None)
            size = D(pos["positionAmt"]) if pos else D(0)
            if pos:
                ref = D(pos["entryPrice"] if isolated else pos["markPrice"])
                equity += size * (mark - ref)
            total = abs(size) + (qty if side == leg else 0)
            mm += maintenance(total * mark, state["tiers"])
        return equity - mm

    safe = price
    if excess(safe) <= 0:
        return "保证金不足"
    danger = D(0)
    if excess(danger) > 0:
        danger = price * 2
        for _ in range(24):
            if excess(danger) <= 0:
                break
            danger *= 2
        else:
            danger = D(0)
    if excess(danger) > 0:
        return "无正数触发价"
    for _ in range(56):
        mid = (danger + safe) / 2
        if excess(mid) > 0:
            safe = mid
        else:
            danger = mid
    return format(safe.quantize(state["tick"].normalize()), "f")


def exchange_costs(entry, reported):
    result = {"cost": entry}
    if not entry or not reported:
        return result
    try:
        price = D(reported)
        if price.is_finite() and price > 0:
            result["breakEven"] = format(price, "f")
            result["breakEvenDelta"] = format(price - D(entry), "+f")
    except InvalidOperation:
        pass
    return result


def shadowed_orders(protected):
    return ({str(r["actual"]) for r in protected if r.get("actual")},
            {r["client"] for r in protected if r.get("pending") and r.get("client")})


class Panel:
    def __init__(self, api, symbol=SYMBOL, base="SOXL", margin="USDT"):
        self.symbol, self.base, self.margin = symbol, base, margin
        self.api = api
        self.protection = vars(api).get("protection")
        self.journal = vars(api).get("journal")
        self.lock = threading.Lock()
        self.state = None
        self.close_reservations = {}
        self.updated = 0
        self.last_action = 0
        self.reverse_at = 0
        self.market = Market(api, symbol)
        self.live = LivePositions(symbol)
        self.orders_checked_at = 0
        self.orders_revision = 0
        self.orders_lock = threading.Lock()
        self.order_updates = threading.Condition(self.orders_lock)
        self.history_lock = threading.Lock()
        self.order_cache = {}
        self.terminal_ids = {}  # Keep a bounded replay guard after evicting full rows.
        self.algo_history = {}
        self.last_order = None
        self.tracked_id = None
        self.history_sync = threading.Event()
        self.history_sync.set()
        self.history_warning = ""
        self.latest_ack = 0
        self.projected_cache = None
        self.balance_update = None
        self.wallet = None
        self.spec = None
        self.spec_time = 0
        self.unknown = None
        self.account_lock = threading.Lock()

    def private(self, endpoint, **params):
        method = {"/fapi/v3/account": "v2/account.status",
                  "/fapi/v3/positionRisk": "v2/account.position"}.get(endpoint)
        if method:
            return self.api.account_socket.request(method, params)
        return self.api.call(endpoint, params, signed=True)

    def settings(self):
        if self.spec and time.monotonic() - self.spec_time < 300:
            return self.spec
        if not self.api.clock_version:
            self.api.sync()
        specs = self.api.exchange_info()["symbols"]
        spec = next((s for s in specs if s["symbol"] == self.symbol), {})
        if spec.get("status") != "TRADING":
            raise ValueError(f"{self.symbol} 当前不可交易")
        account_config = self.api.account_config()
        if not account_config["dualSidePosition"]:
            raise ValueError("当前为单向持仓，请在币安选择双向持仓后使用")
        cfg = self.private("/fapi/v1/symbolConfig", symbol=self.symbol)[0]
        tiers = self.private("/fapi/v1/leverageBracket", symbol=self.symbol)[0]["brackets"]
        fees = self.private("/fapi/v1/commissionRate", symbol=self.symbol)
        filters = {f["filterType"]: f for f in spec["filters"]}
        lot = filters["LOT_SIZE"]
        self.spec = dict(lev=D(cfg["leverage"]), cap=D(cfg["maxNotionalValue"]),
                         multi_asset=account_config["multiAssetsMargin"],
                         isolated=cfg["marginType"].upper() == "ISOLATED",
                         tick=D(filters["PRICE_FILTER"]["tickSize"]), step=D(lot["stepSize"]),
                         minimum=D(lot["minQty"]), maximum=D(lot["maxQty"]),
                         minNotional=D(filters["MIN_NOTIONAL"]["notional"]),
                         tiers=tiers, taker=D(fees["takerCommissionRate"]), fee=max(D(0), D(fees["makerCommissionRate"])))
        market_lot = filters.get("MARKET_LOT_SIZE", lot)
        self.spec.update(marketStep=D(market_lot["stepSize"]) or self.spec["step"],
                         marketMinimum=D(market_lot["minQty"]),marketMaximum=D(market_lot["maxQty"]))
        self.spec_time = time.monotonic()
        return self.spec

    def book(self):
        book = self.market.snapshot()
        if not book.get("bids"):
            raise ValueError("等待新盘口")
        return book

    def change_leverage(self, value):
        if not isinstance(value, str) or value not in ("1", "5", "10", "15", "20"):
            raise ValueError("请选择 1、5、10、15 或 20 倍杠杆")
        if not self.lock.acquire(False):
            raise ValueError("上一操作处理中")
        try:
            with self.account_lock:
                maximum = max(int(t["initialLeverage"]) for t in self.settings()["tiers"])
                if int(value) > maximum:
                    raise ValueError(f"本合约最高 {maximum}×")
                self.spec = self.state = None
                result = self.api.leverage(self.symbol, int(value))
                return f"币安已设置 {self.symbol} 杠杆 {result['leverage']}×"
        finally:
            self.last_action = time.monotonic()
            self.lock.release()

    def refresh(self):
        previous = self.updated
        with self.account_lock:
            if self.state and self.updated > max(previous, self.last_action):
                return self.state
            return self._refresh()

    def _refresh(self):
        start = time.monotonic()
        spec = self.settings()
        version = self.live.version
        balance_before = self.balance_update
        account = self.private("/fapi/v3/account")
        asset = next(a for a in account["assets"] if a["asset"] == self.margin)
        if spec["multi_asset"]:
            balance, equity, unit = account["totalWalletBalance"], account["totalMarginBalance"], "USD"
        else:
            balance, equity, unit = asset["walletBalance"], asset["marginBalance"], self.margin
        wallet = dict(balance=balance, equity=equity, unit=unit, readAt=time.time_ns() // 1_000_000)
        positions = self.private("/fapi/v3/positionRisk")
        live = self.live.snapshot()
        reuse_orders = live is not None and not self.unknown and time.monotonic()-self.orders_checked_at < 900
        orders = live[1] if reuse_orders else self.private("/fapi/v1/openOrders", symbol=self.symbol)
        if not reuse_orders:
            self.orders_checked_at = time.monotonic()
        current = [p for p in positions if p["symbol"] == self.symbol and D(p["positionAmt"])]
        state = dict(spec, positions=current, orders=orders, available=D(asset["availableBalance"]),
                     crossEquity=D(asset["crossWalletBalance"]) + D(asset["crossUnPnl"]),
                     otherMM=sum(D(p["maintMargin"]) for p in positions if p["symbol"] != self.symbol
                                 and p["marginAsset"] == self.margin and not D(p["isolatedWallet"])))
        if spec["multi_asset"] and not spec["isolated"]:
            # Binance reports multi-asset totals in USD. Approximate 1 USDT = 1 USD.
            state.update(crossEquity=D(account["totalMarginBalance"]),
                         available=D(account["availableBalance"]),
                         otherMM=max(D(0), D(account["totalMaintMargin"]) -
                                     sum(D(p["maintMargin"]) for p in current)))
        # Anchor the delta to the same exchange response as availableBalance.
        # The position-risk read below the account read can span another fill.
        if version != self.live.version and "positions" in account:
            legs = [p for p in account["positions"] if p["symbol"] == self.symbol]
            if all("positionInitialMargin" in p and "openOrderInitialMargin" in p
                   and "unrealizedProfit" in p for p in legs):
                state["marginAnchor"] = sum((D(p["positionInitialMargin"]) + D(p["openOrderInitialMargin"])
                                             for p in legs), D(0))
                state["pnlAnchor"] = sum((D(p["unrealizedProfit"]) for p in legs), D(0))
        if "marginAnchor" not in state and self.state and self.live.synced and version != self.live.version:
            return self.state
        state.update(wallet=wallet, assetBalance=asset.get("walletBalance"),
                     balanceTime=int(asset.get("updateTime") or (balance_before or (0,))[0]))
        self.wallet = wallet
        self.live.reconcile(version, current, orders)
        self.state, self.updated = state, start
        return state

    def metrics(self, state, book, key, mode="QUEUE"):
        side, leg = ACTIONS[key]
        if mode not in MODES:
            raise ValueError("无效挂价方式")
        opponent = mode.startswith("OPPONENT") or mode == "MARKET"
        levels = book["bids" if (side == "BUY") != opponent else "asks"]
        index = 4 if mode.endswith("_5") else 0
        if len(levels) <= index:
            raise ValueError("盘口档位不足")
        price = D(levels[index])
        fee = state["taker"] if opponent else state["fee"]
        pos = next((p for p in state["positions"] if p["positionSide"] == leg), None)
        held = abs(D(pos["positionAmt"])) if pos else D(0)
        orders = [o for o in state["orders"] if o["positionSide"] == leg and o["side"] == side]
        pending = sum(D(o["origQty"]) - D(o["executedQty"]) for o in orders)
        if key in "as":
            limit = held - pending + self.protected_pending(state,leg)
        else:
            cash = state["available"] / (price * (1 / state["lev"] + fee))
            limit = min(cash, state["cap"] / price - held - pending)
        limit = max(D(0), min(limit, state["maximum"]))
        maximum = (limit / state["step"]).to_integral_value(rounding=ROUND_FLOOR) * state["step"]
        return price, held, maximum

    def balance_event(self, event):
        for asset in event["a"].get("B", []):
            if asset["a"] == self.margin and "wb" in asset:
                stamp = int(event["T"])
                if not self.balance_update or stamp >= self.balance_update[0]:
                    self.balance_update = (stamp, D(asset["wb"]))

    @staticmethod
    def margin_and_pnl(positions, orders, mark, leverage):
        used = pnl = D(0)
        for position in positions:
            size = D(position["positionAmt"])
            used += abs(size) * mark
            pnl += size * (mark - D(position["entryPrice"]))
        for order in orders:
            if (order["side"], order["positionSide"]) in (ACTIONS["q"], ACTIONS["w"]):
                price = D(order.get("price") or 0) or mark
                used += (D(order["origQty"]) - D(order["executedQty"])) * price
        return used / leverage, pnl

    def streamed_state(self, state, book=None):
        # Reuse the display projection on order entry when its inputs still match.
        baseline = state
        reference = (book.get("mark") or book["bids"][0]) if book and book.get("bids") else None
        inputs = (self.live.version, self.balance_update, reference)
        cached = self.projected_cache
        if cached and cached[0] is baseline and cached[1] == inputs:
            return cached[2]
        live = self.live.snapshot(with_break_even=True)
        changed = False
        if live:
            legs, orders, _, prices = live
            old_positions = {p["positionSide"]: p for p in state["positions"]}
            positions = []
            for leg, (size, entry) in legs.items():
                old = old_positions.get(leg, {})
                changed |= D(size) != D(old.get("positionAmt", 0)) or D(entry) != D(old.get("entryPrice", 0))
                if D(size):
                    position = dict(old, positionSide=leg, positionAmt=size, entryPrice=entry, breakEvenPrice=prices.get(leg))
                    if state["isolated"] and D(size) != D(old.get("positionAmt", 0)):
                        # Retain allocated margin on the surviving quantity and add initial margin on fills.
                        before, after = abs(D(old.get("positionAmt", 0))), abs(D(size))
                        wallet = D(old.get("isolatedWallet", 0))
                        if after < before:
                            wallet *= after / before
                        else:
                            wallet += (after * D(entry) - before * D(old.get("entryPrice", 0))) / state["lev"]
                        position["isolatedWallet"] = max(D(0), wallet)
                    positions.append(position)
            if book and book.get("bids"):
                mark = D(book.get("mark") or book["bids"][0])
                baseline_mark = next((D(p["markPrice"]) for p in state["positions"]
                                      if D(p.get("markPrice") or 0) > 0), mark)
                previous_margin, previous_pnl = self.margin_and_pnl(
                    state["positions"], state["orders"], baseline_mark, state["lev"])
                if "marginAnchor" in state:
                    previous_margin = state["marginAnchor"]
                    previous_pnl = state["pnlAnchor"]
                margin, pnl = self.margin_and_pnl(positions, orders, mark, state["lev"])
                update = self.balance_update
                cash_delta = D(0)
                if update and update[0] >= state.get("balanceTime", 0) and state.get("assetBalance") is not None:
                    cash_delta = update[1] - D(state["assetBalance"])
                pnl_delta = pnl - previous_pnl
                free_delta = cash_delta + previous_margin - margin
                if not state["isolated"]:
                    free_delta += pnl_delta
                state = dict(state, available=max(D(0), state["available"] + free_delta))
                if not state["isolated"] and "crossEquity" in state:
                    state["crossEquity"] += cash_delta + pnl_delta
                    for position in positions:
                        position["markPrice"] = mark
                if "wallet" in state:
                    wallet = state["wallet"]
                    state["wallet"] = dict(wallet, balance=str(D(wallet["balance"]) + cash_delta),
                                           equity=str(D(wallet["equity"]) + cash_delta + pnl_delta))
            state = dict(state, orders=orders, positions=positions)
        result = state, changed
        self.projected_cache = (baseline, inputs, result)
        return result

    def protected_pending(self,state,leg):
        return sum((D(o["origQty"])-D(o["executedQty"]) for o in state["orders"]
                    if o.get("clientOrderId","").startswith("protect-") and o["positionSide"]==leg),D(0))

    def close_details(self, value=None):
        snapshot = self.live.snapshot(with_break_even=True)
        state = self.state
        if snapshot is None or not state:
            return None
        legs, orders, _, prices = snapshot
        details = {}
        for key in ("a", "s"):
            side, leg = ACTIONS[key]
            held = abs(D(legs.get(leg,("0","0"))[0]))
            pending = sum(D(o["origQty"])-D(o["executedQty"]) for o in orders
                          if o["side"]==side and o["positionSide"]==leg and not o.get("clientOrderId","").startswith("protect-"))
            maximum = max(D(0),min(state["maximum"],held-pending))
            details[key] = dict(held=str(held), maximum=str(maximum),
                                **exchange_costs(legs[leg][1] if held else None, prices.get(leg)))
            if value:
                qty = amount(value)
                candidate = min(qty,maximum)
                details[key]["executable"] = str(candidate if qty % state["step"] == 0 and candidate >= state["minimum"] else 0)
        return details

    def flatten(self):
        symbol = self.symbol
        def positions():
            return [p for p in self.api.account_socket.request("v2/account.position",dict(symbol=symbol))
                    if D(p["positionAmt"])]
        def ordinary():
            return self.private("/fapi/v1/openOrders",symbol=symbol)
        with self.lock:
            self.settings()
            if self.unknown:
                raise ValueError("有待核对委托，请先核实")
            try:
                self.cancel_all()
                errors = []
                for p in positions():
                    leg = p["positionSide"]
                    if leg not in ("LONG","SHORT"):
                        raise ValueError("需要双向持仓模式")
                    cid = PREFIX + uuid4().hex[:26]
                    try:
                        self.api.write("POST",dict(symbol=symbol,side="SELL" if leg=="LONG" else "BUY",
                                       positionSide=leg,type="MARKET",quantity=format(abs(D(p["positionAmt"])),"f"),
                                       newClientOrderId=cid,newOrderRespType="RESULT"))
                    except (ConnectionError, ExchangeError, ValueError) as exc:
                        errors.append(f"{leg} · {exc}")
                        if isinstance(exc, ConnectionError) or (isinstance(exc, ExchangeError) and
                                (exc.status >= 500 or exc.code in (-1006,-1007))):
                            self.unknown = cid
                            break
                remaining = positions()
                if remaining or errors:
                    return "退出待核对 · "+ " / ".join([p["positionSide"]+" "+p["positionAmt"] for p in remaining]+errors)
                if ordinary() or self.private("/fapi/v1/openAlgoOrders",symbol=symbol):
                    return "退出待核对 · 仍有挂单"
                return "已全平"
            finally:
                self.live.invalidate()
                self.last_action = time.monotonic()

    def cancel_all(self):
        guard = self.protection.lock if self.protection else nullcontext()
        with guard:
            try:
                for path in ("allOpenOrders", "algoOpenOrders"):
                    self.api._request("/fapi/v1/"+path, dict(symbol=self.symbol), method="DELETE", signed=True)
                if self.protection:
                    for cid,g in list(self.protection.groups.items()):
                        if g["symbol"]==self.symbol:
                            self.protection.discard(cid, reason="全部撤销")
            finally:
                self.live.invalidate()
                self.history_sync.set()
        return "已全撤 · "+self.symbol

    def reversal_receipt(self, client, initial=None):
        if initial and initial.get("status") not in (None,"NEW","PARTIALLY_FILLED"):
            return initial
        def terminal():
            for _,row in self.order_cache.values():
                if row.get("client")==client and row["status"] not in ("NEW","PARTIALLY_FILLED"):
                    return dict(status=row["status"],executedQty=row["filled"],avgPrice=row["average"],
                                orderId=row["id"],updateTime=row["updated"])
        with self.order_updates:
            receipt=self.order_updates.wait_for(terminal,timeout=2)
        if not receipt:
            receipt=self.private("/fapi/v1/order",symbol=self.symbol,origClientOrderId=client)
        if receipt.get("status") in (None,"NEW","PARTIALLY_FILLED"):
            raise ValueError("反手成交结果待核对")
        return receipt

    def reverse(self, key, percentages):
        close, opening = ("a","w") if key=="o" else ("s","q")
        side,leg=ACTIONS[close]
        symbol=self.symbol
        if self.unknown or not self.state:
            raise ValueError("等待账户核对")
        # A new position query also fences repeated keypresses after a completed reversal.
        def held():
            rows=self.private("/fapi/v3/positionRisk",symbol=symbol)
            return sum(abs(D(r["positionAmt"])) for r in rows if r["positionSide"]==leg)
        live=self.live.snapshot()
        initial=abs(D(live[0].get(leg,("0",))[0])) if live else held()
        if not initial:
            return "无可反手持仓"
        ordinary=list(live[1]) if live else self.private("/fapi/v1/openOrders",symbol=symbol)
        reserved=sum(D(o["origQty"])-D(o["executedQty"]) for o in ordinary
                     if (o["side"],o["positionSide"])==(side,leg) and not o.get("clientOrderId","").startswith("protect-"))
        available=max(D(0),initial-reserved)
        if not available:
            return "无可反手持仓"
        for path,algo in (("openOrders",False),("openAlgoOrders",True)):
            for order in (self.private("/fapi/v1/"+path,symbol=symbol) if algo else ordinary):
                if (order["side"],order["positionSide"])!=(side,leg) or (order.get("clientAlgoId") or order.get("clientOrderId","")).startswith("protect-"):
                    continue
                if algo:
                    self.api._request("/fapi/v1/algoOrder",dict(algoId=order["algoId"]),method="DELETE",signed=True)
                else:
                    self.api.cancel(symbol,order["clientOrderId"])
        if self.protection:
            self.protection.resize(symbol,leg)
        n=min(available,held())
        if not n:
            return "无可反手持仓"
        state=self.state
        step=state["marketStep"]
        if n%step or not state["marketMinimum"]<=n<=state["marketMaximum"]:
            raise ValueError("持仓数量不符合市价委托限制")
        def send(action,size):
            cid=PREFIX+uuid4().hex[:26]
            side,leg=ACTIONS[action]
            if action==opening and self.protection:
                self.protection.register(cid,symbol,leg,state["tick"],percentages)
            try:
                receipt=self.api.write("POST",dict(symbol=symbol,side=side,positionSide=leg,type="MARKET",
                    quantity=format(size,"f"),newClientOrderId=cid,newOrderRespType="RESULT"))
            except ValueError:
                if self.protection:
                    self.protection.discard(cid)
                    self.protection.settle_close(cid,D(0))
                raise
            except (ConnectionError,ExchangeError) as exc:
                if isinstance(exc,ConnectionError) or exc.status>=500 or exc.code in (-1006,-1007):
                    self.unknown=cid
                    receipt=None
                else:
                    if self.protection:
                        self.protection.discard(cid)
                        self.protection.settle_close(cid,D(0))
                    raise
            self.unknown=cid
            receipt=self.reversal_receipt(cid,receipt)
            self.unknown=None
            if self.journal and receipt.get("orderId") is not None:
                stamp = receipt.get("updateTime") or self.api.now()
                raw = dict(time=stamp, side=side, positionSide=leg, origQty=str(size),
                           price="0", avgPrice="0", executedQty="0", type="MARKET", clientOrderId=cid)
                raw.update(receipt)
                with self.orders_lock:
                    self.record_order(raw, stamp)
            if self.protection and receipt.get("status")=="FILLED":
                self.protection.queue.put(dict(e="ORDER_TRADE_UPDATE",T=receipt.get("updateTime",int(time.time()*1000)),
                                               o=dict(c=cid,X="FILLED",z=receipt["executedQty"],ap=receipt.get("avgPrice"),i=receipt["orderId"])))
            return receipt
        try:
            closed=send(close,n)
            if closed.get("status")!="FILLED" or D(closed["executedQty"])!=n:
                raise ValueError("平仓未完整成交，请核对持仓")
            try:
                opened=send(opening,n)
            except ExchangeError as exc:
                if exc.code!=-2019:
                    raise
                self.live.invalidate()
                state=self.refresh()
                book=self.book()
                discounted=dict(state,available=state["available"]*D(".95"))
                price,_,maximum=self.metrics(discounted,book,opening,"MARKET")
                reduced=min(n,maximum,state["marketMaximum"])//step*step
                if reduced<state["marketMinimum"] or reduced<=0 or reduced*price<state["minNotional"]:
                    raise ValueError("旧仓已平，剩余保证金不足最小开仓量") from None
                error_log.logger.info("反手保证金不足，调整数量 %s → %s",n,reduced)
                opened=send(opening,reduced)
                n=reduced
            if self.journal and closed.get("orderId") and opened.get("orderId"):
                self.journal.link(symbol, closed["orderId"], dict(reverseId=str(opened["orderId"])))
                self.journal.link(symbol, opened["orderId"], dict(reverseId=str(closed["orderId"])))
            if opened.get("status")!="FILLED":
                return f"旧仓已平 · 反向委托 {n} 待核对"
            return f"已反手 · {n}"
        finally:
            # Preserve fills already delivered by the user stream. Force a fresh
            # account baseline even if only the closing leg succeeded.
            self.reverse_at = self.last_action = time.monotonic()
            self.orders_checked_at = 0
            self.history_sync.set()

    def trade(self, key, value, mode="QUEUE", market=False, order_id=None, tp=None, sl=None, group=None, kind=None):
        start = time.monotonic_ns()
        if not self.lock.acquire(False):
            raise ValueError("上一操作处理中")
        try:
            percentages=rates(tp,sl) if key in ("q","w","o","p") else ("0","0")
            if key in ("q","p") and D(percentages[1])>=100 or key in ("w","o") and D(percentages[0])>=100:
                raise ValueError("保护百分比对应的委托价格必须大于零")
            if any(map(D,percentages)) and not self.live.connected:
                raise ValueError("等待账户推送连接后再提交受保护的开仓单")
            if key in ("o","p"):
                return self.reverse(key,percentages)
            if key=="cancelAll":
                return self.cancel_all()
            if key == "cancel":
                # A stale or malformed single-side request must never fall
                # through to canceling a whole group or the latest order.
                if kind is not None or group is not None:
                    if not isinstance(group, str) or not group or not self.protection:
                        raise ValueError("保护单信息无效，请核对挂单")
                    if kind is not None:
                        if kind not in ("tp", "sl") or not isinstance(order_id, str) or not order_id:
                            raise ValueError("请选择有效的保护单")
                        self.protection.cancel_side(group, self.symbol, kind, order_id)
                        return "已撤销止盈" if kind == "tp" else "已撤销止损"
                    self.protection.cancel_group(group, self.symbol)
                    return "已撤销保护组"
                live = self.live.snapshot()
                orders = list(live[1]) if live else list((self.state or {}).get("orders", []))
                by_id = {str(o["orderId"]):o for o in orders}
                with self.orders_lock:
                    for oid,(_,row) in self.order_cache.items():
                        if row["status"] not in ("NEW","PARTIALLY_FILLED"):
                            by_id.pop(oid,None)
                        else:
                            side,leg = next((pair for key,pair in ACTIONS.items()
                                             if {"q":"开多","w":"开空","a":"平多","s":"平空"}[key]==row["direction"]),("",""))
                            by_id[oid] = dict(orderId=oid,time=row["time"],clientOrderId=row["client"],side=side,positionSide=leg,
                                              origQty=row["quantity"],executedQty=row["filled"])
                protected=self.protection.rows(self.symbol) if self.protection else []
                unavailable = {r["id"] for r in protected if not r.get("cancelable", True)}
                actual, pending = shadowed_orders(protected)
                unavailable.update(actual)
                unavailable.update(oid for oid, order in by_id.items() if order.get("clientOrderId") in pending)
                if str(order_id) in unavailable:
                    raise ValueError("保护单状态待确认")
                protected = [r for r in protected if r["id"] not in unavailable]
                for oid in unavailable:
                    by_id.pop(oid, None)
                protected_by_id={r["id"]:r for r in protected}
                if order_id is None and protected:
                    candidates=[(o.get("time",0),int(oid),oid) for oid,o in by_id.items() if oid not in protected_by_id]
                    candidates.extend((r["groupTime"],int(r["id"].split(":")[-1]),r["id"]) for r in protected)
                    order_id=max(candidates)[2]
                if str(order_id) in protected_by_id:
                    self.protection.cancel_group(protected_by_id[str(order_id)]["group"],self.symbol)
                    return "已撤销保护组"
                if order_id is not None:
                    order = by_id.get(str(order_id))
                    if order is None:
                        raise ValueError("该订单已结束或不在当前挂单中")
                    receipt = self.api.write("DELETE", dict(symbol=self.symbol, orderId=int(order_id)))
                else:
                    if not by_id:
                        raise ValueError("没有可撤挂单")
                    order = max(by_id.values(), key=lambda o: (o.get("time",0), int(o["orderId"])))
                    receipt = self.api.cancel(self.symbol, order["clientOrderId"])
                if isinstance(receipt,dict) and receipt.get("status")=="CANCELED":
                    oid = str(order["orderId"])
                    stamp = receipt.get("updateTime") or int(time.time()*1000)
                    with self.orders_lock:
                        old = self.order_cache.get(oid,(0,{}))[1]
                        raw = dict(order,time=old.get("time",stamp),price=old.get("price","0"),
                                   avgPrice=old.get("average","0"),_cancelReceipt=True)
                        raw.update(receipt)
                        self.record_order(raw,stamp)
                        self.tracked_id = oid
                        self.last_order = self.order_cache[oid][1]
                    if self.journal:
                        self.journal.link(self.symbol, oid, dict(cancelReason="手动撤单"))
                    self.live.canceled(int(oid),receipt)
                    self.close_reservations.pop(oid,None)
                return f"已撤单 #{order['orderId']}"
            if key not in ACTIONS:
                raise ValueError("无效操作")
            if mode not in MODES:
                raise ValueError("无效挂价方式")
            if market and key in "qw" and mode != "MARKET":
                raise ValueError("开仓市价单必须选用市价策略")
            market = market or mode == "MARKET"
            if market:
                mode = "MARKET"
            qty = amount(value)
            if self.unknown:
                raise ValueError("上一笔回执未知，正在后台核对")
            state = self.state
            if not state:
                raise ValueError("合约与账户数据准备中")
            closes = self.close_details() if key in "as" and not market else None
            baseline = state
            if market and key in "as":
                state, _ = self.streamed_state(state)
                side, leg = ACTIONS[key]
                held = sum(abs(D(p["positionAmt"])) for p in state["positions"] if p["positionSide"]==leg)
                pending = sum(D(o["origQty"])-D(o["executedQty"]) for o in state["orders"]
                              if o["positionSide"]==leg and o["side"]==side and not o.get("clientOrderId","").startswith("protect-"))
                maximum = max(D(0),held-pending)
            elif closes is not None:
                maximum = D(closes[key]["maximum"])
            else:
                book = self.book()
                state, _ = self.streamed_state(state, book)
                price, _, maximum = self.metrics(state, book, key, mode)
            if key in "as" and closes is None and (not market or state is baseline):
                reserved = sum(size for leg,size,stamp in self.close_reservations.values()
                               if leg==key and stamp>=self.updated)
                maximum = max(D(0),maximum-reserved)
            if qty % state["step"]:
                raise ValueError(f"数量步长为 {state['step']}")
            if key in "as":
                qty = min(qty, maximum)
            if qty < state["minimum"] or qty > maximum:
                raise ValueError(f"当前可委托数量为 {maximum}")
            if key in "qw" and qty * price < state["minNotional"]:
                raise ValueError(f"开仓委托至少 {state['minNotional']} {self.margin}")
            if market:
                step = state.get("marketStep",state["step"])
                if qty % step or qty < state.get("marketMinimum",state["minimum"]) or qty > state.get("marketMaximum",state["maximum"]):
                    raise ValueError("数量不符合合约市价委托限制")
            side, leg = ACTIONS[key]
            cid = PREFIX + uuid4().hex[:26]
            if self.protection and key in "qw":
                self.protection.register(cid,self.symbol,leg,state["tick"],percentages)
            deferred=False
            if self.protection and key in "as":
                try:
                    live=self.live.snapshot()
                    capacity=None
                    if live is not None:
                        held=abs(D(live[0].get(leg,("0",))[0]))
                        pending=sum(D(o["origQty"])-D(o["executedQty"]) for o in live[1]
                                    if o["positionSide"]==leg and o["side"]==side
                                    and not o.get("clientOrderId","").startswith("protect-"))
                        capacity=min(maximum,max(D(0),held-pending))
                    deferred=self.protection.plan_close(self.symbol,leg,qty,cid,capacity)
                except Exception:
                    self.protection.settle_close(cid,D(0))
                    raise
            try:
                params = dict(symbol=self.symbol,side=side,positionSide=leg,quantity=format(qty,"f"),
                              newClientOrderId=cid,newOrderRespType="ACK")
                if market:
                    params["type"] = "MARKET"
                else:
                    params.update(type="LIMIT",timeInForce="GTX" if mode.startswith("QUEUE") else "GTC",priceMatch=mode)
                result = self.api.write("POST",params)
            except ValueError:
                if self.protection:
                    self.protection.discard(cid)
                    self.protection.settle_close(cid,D(0))
                raise
            except (ConnectionError, ExchangeError) as exc:
                if isinstance(exc, ConnectionError) or exc.status >= 500 or exc.code in (-1006, -1007):
                    self.live.invalidate()
                    self.unknown = cid
                    raise ValueError(f"委托状态待核对 {cid}，请查看币安订单记录") from None
                if self.protection:
                    self.protection.discard(cid)
                    self.protection.settle_close(cid,D(0))
                raise
            if deferred:
                self.protection.queue.put(dict(e="ORDER_TRADE_UPDATE",o=dict(c=cid,X=result.get("status","NEW"),z=result.get("executedQty","0"))))
            self.latest_ack = int(result["orderId"])
            self.live.accepted(self.latest_ack,cid,leg,side,qty)
            stamp = result.get("updateTime") or int(time.time() * 1000)
            raw = dict(time=stamp, side=side, positionSide=leg, origQty=str(qty),
                       price="0", avgPrice="0", executedQty="0", status="NEW")
            raw.update(result)
            raw["clientOrderId"] = cid
            with self.orders_lock:
                self.tracked_id = str(result["orderId"])
                self.record_order(raw, stamp, ack=True)
                self.last_order = self.order_cache[self.tracked_id][1]
                self.last_order["priceMatch"] = "MARKET" if market else mode
                if "_sent" in result:
                    first = result.get("_firstSent",result["_sent"])
                    self.last_order["timing"].update(prep=round((first-start)/1e6),
                                                    retry=round((result["_sent"]-first)/1e6),
                                                    rpc=round((result["_received"]-result["_sent"])/1e6))
            if key in "as":
                self.close_reservations = {oid:r for oid,r in self.close_reservations.items() if r[2]>=self.updated}
                self.close_reservations[str(result["orderId"])] = (key,qty,time.monotonic())
            return f"已提交 {qty} · {'市价' if market else MODES[mode]} · #{result['orderId']}"
        finally:
            self.last_action = time.monotonic()
            self.lock.release()

    def history(self):
        if self.journal:
            return self.journal.read(self.symbol, {"hideCanceled": False})["history"]
        return self.order_rows(self.private("/fapi/v1/openOrders", symbol=self.symbol))

    def order_rows(self, orders):
        directions = {("BUY", "LONG"): "开多", ("SELL", "LONG"): "平多",
                      ("SELL", "SHORT"): "开空", ("BUY", "SHORT"): "平空"}
        return [dict(id=str(o["orderId"]), time=o["time"], direction=directions.get((o["side"], o["positionSide"]),
                     "买入" if o["side"] == "BUY" else "卖出"), quantity=o["origQty"],
                     filled=o["executedQty"], price=o["price"], average=o.get("avgPrice","0"), status=o["status"])
                for o in sorted(orders, key=lambda row: (row["time"], row["orderId"]), reverse=True)]

    def pushed_algo(self,event):
        order=event["o"]
        if order["X"] not in ("CANCELED","EXPIRED","REJECTED") or order.get("ai") not in (None, "", 0, "0"):
            return
        raw=dict(orderId=order["aid"],side=order["S"],positionSide=order["ps"],time=event["T"],
                 origQty=order["q"],executedQty=order.get("aq") or "0",price=order.get("tp") or "0",
                 avgPrice=order.get("ap") or "0",status=order["X"])
        row=self.order_rows([raw])[0]
        row.update(id="algo:"+row["id"],updated=event["T"])
        symbol = order.get("s", self.symbol)
        if self.journal:
            self.journal.record(symbol, row)
        if symbol != self.symbol:
            return
        with self.orders_lock:
            self.algo_history[row["id"]]=row
            if len(self.algo_history)>20:
                del self.algo_history[min(self.algo_history,key=lambda k:self.algo_history[k]["updated"])]
            self.orders_revision+=1

    def pushed_order(self, event):
        o = event["o"]
        raw = dict(orderId=o["i"], clientOrderId=o.get("c",""), time=o.get("T", event["T"]), side=o["S"], positionSide=o["ps"],
                   origQty=o["q"], executedQty=o["z"], price=o["p"], avgPrice=o["ap"], status=o["X"])
        raw["priceMatch"] = "MARKET" if o.get("o")=="MARKET" else o.get("pm")
        raw["_event"] = True
        if o.get("x") == "TRADE" and D(o.get("l","0")) == D(o["z"]) > 0:
            raw["_firstFill"] = raw["time"]
        if o.get("s", self.symbol) != self.symbol:
            if self.journal:
                row = self.order_rows([raw])[0]
                row.update(updated=event["T"], client=raw["clientOrderId"], priceMatch=raw["priceMatch"])
                self.journal.record(o["s"], row)
            return
        with self.orders_lock:
            self.record_order(raw, event["T"])
            self.order_updates.notify_all()
            if self.unknown and raw["clientOrderId"]==self.unknown:
                self.unknown = None

    def record_order(self, raw, stamp, ack=False):
        # Called under orders_lock. An accepted order may already have filled.
        row = self.order_rows([raw])[0]
        key = row["id"]
        previous = self.order_cache.get(key)
        working = ("NEW", "PARTIALLY_FILLED")
        if not previous and not ack and key in self.terminal_ids and row["status"] in working:
            return
        if previous:
            old_stamp, old = previous
            if (ack or (old["status"] not in working and row["status"] in working)
                    or (old["status"] == "FILLED" and row["status"] != "FILLED")):
                return
            if old_stamp > stamp or D(row["filled"]) < D(old["filled"]):
                return
            if (row["status"] == old["status"] == "FILLED" and not positive(row["average"])
                    and positive(old.get("average"))):
                row["average"] = old["average"]
            row["time"] = min(old["time"], row["time"])
        timing = previous[1].get("timing",{}).copy() if previous else {}
        if not ack:
            if raw.get("_event"):
                if row["status"] == "NEW":
                    timing.setdefault("created", stamp)
            elif "updateTime" in raw and "orderId" in raw and raw.get("_cancelReceipt") is not True:
                timing["created"] = raw["time"]
            if "_firstFill" in raw:
                timing["firstFill"] = raw["_firstFill"]
            if row["status"] == "FILLED":
                timing.setdefault("filledAt",stamp)
        row["priceMatch"] = ("MARKET" if raw.get("type")=="MARKET" else raw.get("priceMatch")) or (previous[1].get("priceMatch") if previous else None)
        row["client"] = raw.get("clientOrderId") or (previous[1].get("client") if previous else "")
        row["updated"] = stamp
        row["timing"] = timing
        # A minimal ACK has no exchange timestamp. The first exchange update wins.
        if previous is None or previous[1] != row:
            self.orders_revision += 1
            if self.journal:
                self.journal.record(self.symbol, row)
        self.order_cache[key] = (0 if ack and row["status"] == "NEW" else stamp, row)
        if key == self.tracked_id or (self.tracked_id is None and raw.get("clientOrderId","").startswith(PREFIX)
                                      and (not self.last_order or int(key) >= int(self.last_order["id"]))):
            self.last_order = row
        if row["status"] not in working:
            finished = sorted((r for _, r in self.order_cache.values() if r["status"] not in working),
                              key=lambda r: (r["updated"], int(r["id"])), reverse=True)
            for expired in finished[20:]:
                self.order_cache.pop(expired["id"])
                self.terminal_ids[expired["id"]] = None
                if len(self.terminal_ids) > 4096:
                    self.terminal_ids.pop(next(iter(self.terminal_ids)))

    def order_lists(self, connected, force=False, options=None):
        with self.history_lock:
            if force or self.history_sync.is_set():
                self.history_sync.clear()
                with self.orders_lock:
                    before = self.order_cache.copy()
                try:
                    opens = self.private("/fapi/v1/openOrders", symbol=self.symbol)
                    seen = {str(o["orderId"]) for o in opens}
                    with self.orders_lock:
                        for key, value in before.items():
                            if (key not in seen and self.order_cache.get(key) is value
                                    and value[1]["status"] in ("NEW", "PARTIALLY_FILLED")):
                                del self.order_cache[key]
                                self.orders_revision += 1
                        for order in opens:
                            self.record_order(order, order.get("updateTime", order["time"]))
                    self.history_warning = ""
                except (ConnectionError, ExchangeError, ValueError) as exc:
                    auth = isinstance(exc, ExchangeError) and exc.code == -2015
                    self.history_warning = ("历史快照鉴权失败（-2015），请核对权限和出口 IP 白名单"
                                            if auth else "订单快照未同步，可按 R 重试")
            with self.orders_lock:
                algo_history=list(self.algo_history.values())
                rows = sorted((row for _, row in self.order_cache.values()),
                              key=lambda r: (r["time"], int(r["id"])), reverse=True)
            working = ("NEW", "PARTIALLY_FILLED")
            protected=self.protection.rows(self.symbol) if self.protection else []
            lookup={r["id"]:r for r in protected}
            ordinary=[]
            actual, pending = shadowed_orders(protected)
            for r in rows:
                if r["id"] in actual or r.get("client") in pending:
                    continue
                if r["status"] in working:
                    if r["id"] in lookup:
                        lookup[r["id"]]["filled"]=r["filled"]
                    else:
                        ordinary.append(r)
            active=sorted(ordinary+protected,key=lambda r:(r.get("groupTime",r["time"]),r.get("group",r["id"]),r.get("kind","")),reverse=True)
            if self.journal:
                try:
                    result = self.journal.read(self.symbol, options or {})
                    result["warning"] = self.history_warning or result["warning"]
                    return dict(open=active, **result)
                except (sqlite3.Error, json.JSONDecodeError) as exc:
                    self.api.report("本地历史", exc)
            # Keep live orders usable if local storage becomes unavailable.
            recent = algo_history + [r for r in rows if r["status"] not in working]
            if (options or {}).get("hideCanceled", True):
                recent = [r for r in recent if D(r["filled"]) > 0]
            recent.sort(key=lambda r: r.get("updated", r["time"]), reverse=True)
            columns = [[r for r in recent if r["direction"] == d] for d in DIRECTIONS]
            return dict(open=active, history=recent[:20], columns=columns, counts=list(map(len, columns)),
                        warning="本地历史不可用，仅显示内存中的近期记录")

    def overview(self, value, mode="QUEUE", force=False):
        if force and self.protection and self.protection.groups:
            self.protection.queue.put(None)
        cid = self.unknown
        if cid:
            previous = self.private("/fapi/v1/order", symbol=self.symbol, origClientOrderId=cid)
            with self.orders_lock:
                self.tracked_id = str(previous["orderId"])
                self.record_order(previous, previous.get("updateTime", previous["time"]))
            if self.unknown == cid:
                self.unknown = None
        state = self.state
        if force or state is None or self.updated < self.reverse_at or time.monotonic() - self.updated >= 60:
            state = self.refresh()
        book = self.book()
        state, _ = self.streamed_state(state, book)
        return self.preview(state, book, value, mode)

    def preview(self, state, book, value, mode):
        qty = amount(value) if value else None
        details = {}
        for key in ACTIONS:
            price, held, maximum = self.metrics(state, book, key, mode)
            item = dict(held=format(held, "f"), maximum=format(maximum, "f"))
            executable = D(0)
            if qty and not qty % state["step"]:
                candidate = min(qty, maximum) if key in "as" else qty
                if state["minimum"] <= candidate <= maximum and (key in "as" or candidate * price >= state["minNotional"]):
                    if mode != "MARKET" or (not candidate % state["marketStep"] and state["marketMinimum"] <= candidate <= state["marketMaximum"]):
                        executable = candidate
            item["executable"] = format(executable, "f")
            position = next((p for p in state["positions"] if p["positionSide"] == ACTIONS[key][1]), None)
            entry = D(position["entryPrice"]) if position else D(0)
            if held:
                item["cost"] = format(entry, "f")
                if key in "as":
                    item.update(exchange_costs(item["cost"], position.get("breakEvenPrice")))
                    mark = D(book.get("mark") or price)
                    item["currentLiq"] = liquidation(state, ACTIONS[key][1], D(0), mark)
            if key in "as" and qty and maximum > 0:
                item["after"] = "已清仓" if min(qty, maximum) == held else item["cost"]
            if key in "qw" and qty:
                if qty <= maximum:
                    projected = (entry * held + price * qty) / (held + qty)
                    item["after"] = format(projected.quantize(state["tick"].normalize()), "f")
                    risk = dict(state, fee=state["taker"]) if mode.startswith("OPPONENT") or mode == "MARKET" else state
                    item["liq"] = liquidation(risk, ACTIONS[key][1], qty, price)
            details[key] = item
        return dict(details=details, step=str(state["step"]), book=book,
                    maxLev=max(int(t["initialLeverage"]) for t in state["tiers"]),
                    mode="逐仓" if state["isolated"] else ("联合保证金全仓" if state["multi_asset"] else "全仓"),
                    lev=str(state["lev"]))


class ContractSession:
    def __init__(self, api):
        self.api = api
        if isinstance(api, ManualExchange) and api.key:
            try:
                api.journal = OrderHistory(api)
            except (OSError, sqlite3.Error) as exc:
                api.report("本地历史", exc)
        self.journal = vars(api).get("journal")
        self.active = (0, Panel(api))
        if self.active[1].protection:
            self.active[1].protection.on_terminal = self.protection_terminal
            if self.journal:
                self.active[1].protection.on_link = self.journal.link
                self.active[1].protection.publish_links()
        self.operations = threading.Lock()
        self.catalog_lock = threading.Lock()
        self.catalog = {}
        self.catalog_time = 0
        self.pending = {}
        self.stream_lock = threading.Lock()
        self.connected = False

    def protection_terminal(self, symbol, receipt):
        panel = self.active[1]
        if panel.symbol != symbol:
            return
        if not all(k in receipt for k in ("orderId", "side", "positionSide", "origQty", "executedQty", "price")):
            panel.history_sync.set()
            return
        stamp = receipt.get("updateTime") or int(time.time()*1000)
        with panel.orders_lock:
            panel.record_order(dict(receipt, time=receipt.get("time", stamp), _cancelReceipt=True), stamp)
        panel.live.canceled(int(receipt["orderId"]), receipt)

    def connection(self, connected):
        with self.stream_lock:
            if self.journal and self.connected != connected:
                self.journal.connection(connected, self.active[1])
            self.connected = connected
            self.active[1].live.connection(connected)
            if connected:
                if self.active[1].protection:
                    self.active[1].protection.queue.put(None)
                panel = self.active[1]
                with panel.orders_lock:
                    panel.history_sync.set()
                    panel.orders_revision += 1

    def event(self, event):
        with self.stream_lock:
            panel = self.active[1]
            if panel.protection and (panel.protection.groups or panel.protection.deferred):
                panel.protection.queue.put(event)
            if event.get("e") == "ACCOUNT_CONFIG_UPDATE":
                with self.api.config_lock:
                    self.api.config = None
                panel.spec_time = 0
            if event.get("e") == "ACCOUNT_UPDATE":
                panel.balance_event(event)
            panel.live.event(event)
            if event.get("e")=="ALGO_UPDATE":
                panel.pushed_algo(event)
            if event.get("e") == "ORDER_TRADE_UPDATE":
                if self.journal:
                    self.journal.fill(event)
                panel.pushed_order(event)

    def contracts(self, force=False):
        with self.catalog_lock:
            if force or not self.catalog or time.monotonic() - self.catalog_time >= 21600:
                rows = self.api.exchange_info(force)["symbols"]
                self.catalog = {r["symbol"]: r for r in rows if r["status"] == "TRADING"
                                and r["contractType"] in ("PERPETUAL", "TRADIFI_PERPETUAL")
                                and r["marginAsset"] in ("USDT", "USDC")
                                and r["marginAsset"] == r["quoteAsset"]}
                self.catalog_time = time.monotonic()
            return self.catalog

    def selection(self):
        version, panel = self.active
        return dict(symbol=panel.symbol, base=panel.base, version=version)

    def checked(self, payload):
        version, panel = self.active
        if payload.get("symbol") != panel.symbol or payload.get("version") != version:
            raise ValueError("当前合约已切换，请刷新窗口")
        return panel

    def operate(self, path, payload):
        if not self.operations.acquire(False):
            raise ValueError("上一操作处理中")
        try:
            panel = self.checked(payload)
            if path == "/select":
                target = payload.get("target")
                row = self.contracts().get(target)
                if not row:
                    raise ValueError("请选择当前可交易的永续合约")
                if target != panel.symbol:
                    new = Panel(self.api, target, row["baseAsset"], row["marginAsset"])
                    self.pending[panel.symbol] = panel.unknown
                    new.unknown = self.pending.get(target)
                    panel.market.stopped.set()
                    with self.stream_lock:
                        new.live.connection(self.connected)
                        self.active = (self.active[0] + 1, new)
                    new.market.start()
                return self.selection()
            if path == "/leverage":
                return dict(message=panel.change_leverage(payload.get("value")))
            before = panel.latest_ack
            message = panel.trade(
                payload["key"], payload.get("qty"), payload.get("mode", "QUEUE"),
                market=payload.get("market") is True, order_id=payload.get("orderId"),
                tp=payload.get("tp"), sl=payload.get("sl"), group=payload.get("group"),
                kind=payload.get("kind"),
            )
            return dict(message=message, orderId=str(panel.latest_ack) if panel.latest_ack != before else None)
        finally:
            self.operations.release()


def start_streams(session):
    session.active[1].market.start()
    stream = UserStream(session.api, session.event, session.connection)
    if session.api.key:
        threading.Thread(target=session.api.trading.maintain, daemon=True).start()
        threading.Thread(target=session.api.account_socket.maintain, daemon=True).start()
        threading.Thread(target=stream.run, daemon=True).start()
    return stream


def main():
    error_log.initialize()
    STORE.mkdir(mode=0o700, parents=True, exist_ok=True)
    # Keep the descriptor open for the full lifetime of the service.
    with (STORE / "instance.lock").open("a") as instance:
        try:
            fcntl.flock(instance, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("SwiftTrade 已在运行，请使用已打开的窗口。", flush=True)
            return
        egress = Binance().public_ip()
        READ_BACKOFF.restore(STORE / "read-backoff", egress)
        error_log.logger.info("启动公网出口 %s，后台读取截止时间 %s", egress or "未知",
                              time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(READ_BACKOFF.until))
                              if READ_BACKOFF.until else "无限制")
        try:
            run_panel()
        except Exception as exc:
            error_log.record("SwiftTrade 启动或运行失败", exc)
            raise


def run_panel():
    profiles = Profiles()
    session = ContractSession(ManualExchange(profiles.pair(profiles.active())))
    user_stream = start_streams(session)
    manual_lock = False
    writes = threading.Lock()
    pending_by_account = {}
    token = secrets.token_urlsafe(32)
    page = Path(__file__).with_name("manual_trade.html").read_bytes()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def reply(self, status, data, mime="application/json"):
            if mime == "application/json":
                data = json.dumps(data).encode()
            self.send_response(status)
            self.send_header("Content-Type", mime)
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Frame-Options", "DENY")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            if self.path != "/" or self.headers.get("Host") != host:
                return self.reply(404, {})
            self.reply(200, page, "text/html; charset=utf-8")

        def change(self, payload):
            nonlocal session, user_stream, manual_lock
            if not writes.acquire(False):
                raise ValueError("上一操作处理中")
            try:
                panel = session.checked(payload)
                if self.path == "/lock":
                    if not isinstance(payload.get("locked"), bool):
                        raise ValueError("交易锁状态无效")
                    manual_lock = payload["locked"]
                    return dict(locked=manual_lock)
                if manual_lock and self.path in ("/trade","/leverage","/flatten"):
                    raise ValueError("手动锁已开启")
                if self.path != "/profiles":
                    if not panel.api.key and self.path != "/select":
                        raise ValueError("请先启用密钥配置")
                    if self.path == "/flatten":
                        return dict(message=panel.flatten())
                    result = session.operate(self.path, payload)
                    if self.path == "/select":
                        result["profile"] = profiles.active()
                    return result
                action = payload.get("action")
                name = payload.get("name", "").strip()
                if action == "add":
                    profiles.add(name, payload.get("key","").strip(), payload.get("secret","").strip())
                elif action == "rename":
                    new_name = payload.get("newName", "").strip()
                    profiles.rename(name, new_name)
                    if name in pending_by_account:
                        pending_by_account[new_name] = pending_by_account.pop(name)
                elif action == "delete":
                    profiles.delete(name)
                    pending_by_account.pop(name, None)
                elif action == "use" and name != profiles.active():
                    if panel.protection and (panel.protection.groups or panel.protection.deferred):
                        raise ValueError("当前账户有自动保护，请先结束或撤销保护后切换账户")
                    api = ManualExchange(profiles.pair(name))
                    if name:
                        api.sync()
                        api.call("/fapi/v3/account", signed=True)
                    new = ContractSession(api)
                    selected = Panel(api,panel.symbol,panel.base,panel.margin)
                    new.active = (session.active[0]+1,selected)
                    session.pending[panel.symbol] = panel.unknown
                    pending_by_account[profiles.active()] = session.pending
                    new.pending = pending_by_account.get(name,{})
                    selected.unknown = new.pending.get(panel.symbol)
                    profiles.select(name)
                    user_stream.stopped.set()
                    panel.market.stopped.set()
                    if panel.protection:
                        panel.protection.queue.put(False)
                    session.api.trading.close()
                    session.api.account_socket.close()
                    if session.journal:
                        session.journal.close()
                    session = new
                    user_stream = start_streams(new)
                return dict(**profiles.view(), current=dict(**session.selection(),profile=profiles.active()))
            finally:
                writes.release()

        def do_POST(self):
            if (self.headers.get("Host") != host or self.headers.get("Origin") != origin
                    or not secrets.compare_digest(self.headers.get("X-Panel", ""), token)):
                return self.reply(403, {})
            try:
                length = int(self.headers.get("Content-Length", 0))
                if not 0 < length <= 4096:
                    raise ValueError("请求长度无效")
                payload = json.loads(self.rfile.read(length))
                if self.path == "/log-tail":
                    path = error_log.DIRECTORY / "errors.log"
                    lines = []
                    if path.exists():
                        with path.open("rb") as stream:
                            stream.seek(max(0, path.stat().st_size - 16000))
                            lines = stream.read().decode("utf-8", "replace").splitlines()[-80:]
                    data = dict(lines=lines)
                elif self.path == "/logs":
                    subprocess.run(["/usr/bin/open",str(error_log.DIRECTORY)],check=True,timeout=5)
                    data = {}
                elif self.path == "/contracts":
                    data = dict(symbols=sorted(session.contracts(payload.get("force") is True)))
                elif self.path == "/current":
                    data = dict(**session.selection(), profile=profiles.active())
                elif self.path in ("/trade", "/leverage", "/select", "/profiles", "/lock", "/flatten"):
                    data = self.change(payload)
                elif self.path == "/history":
                    panel = session.checked(payload)
                    data = panel.order_lists(session.connected, payload.get("force") is True, payload) if panel.api.key else dict(open=[],history=[])
                elif self.path in ("/book", "/state"):
                    panel = session.checked(payload)
                    if self.path == "/state":
                        data = panel.overview(payload.get("qty"), payload.get("mode","QUEUE"), payload.get("force") is True)
                    else:
                        data = panel.market.snapshot()
                        data["usage"] = READ_BACKOFF.summary()
                        data["issues"].update(panel.api.diagnostics())
                        for label, channel in (("交易 WS", panel.api.trading), ("账户 WS", panel.api.account_socket)):
                            if channel.issue:
                                data["issues"][label] = channel.issue
                            if channel.rpc_issue:
                                data["issues"][label + " 请求"] = channel.rpc_issue
                        if data.get("lights") and data.get("bids") and panel.spec:
                            midpoint = (D(data["bids"][0]) + D(data["asks"][0])) / 2
                            lights = dict(data["lights"])
                            if lights["limit"] is not None:
                                lights["limit"] = max(lights["limit"],float(200 * panel.spec["tick"] / midpoint))
                            data["lights"] = lights
                        data["positionSizes"] = ({p["positionSide"]:p["positionAmt"] for p in panel.state["positions"]}
                                                 if panel.state else {})
                        data["positionSizes"].update(panel.live.position_sizes())
                        with panel.orders_lock:
                            data["lastOrder"] = panel.last_order
                        data["orderUncertain"] = bool(panel.unknown)
                        data.update(locked=manual_lock, wallet=panel.wallet, closes=panel.close_details(payload.get("qty")),
                                    ordersRevision=panel.orders_revision+(panel.protection.revision if panel.protection else 0)+(panel.journal.revision if panel.journal else 0), pingMs=panel.api.trading.ping_ms,
                                    tradingReady=bool(panel.api.key) and panel.api.trading.ready, privateReady=session.connected)
                        if payload.get("recovered") is True:
                            error_log.logger.warning("浏览器与本地交易服务连接已恢复")
                        gray = payload.get("gray")
                        if isinstance(gray,str) and gray and re.fullmatch(r"[一-龥|]{1,64}",gray):
                            error_log.logger.info("平仓键状态 %s %s，仓位 %s，可平 %s",panel.symbol,gray,
                                                  data["positionSizes"],data["closes"])
                        state = panel.state
                        mode = payload.get("mode", "QUEUE")
                        levels = 5 if mode.endswith("_5") else 1
                        if (state
                                and min(len(data.get(side, [])) for side in ("asks", "bids")) >= levels):
                            projected, _ = panel.streamed_state(state, data)
                            data["wallet"] = projected.get("wallet", panel.wallet)
                            data["preview"] = panel.preview(projected, data, payload.get("qty"), mode)["details"]
                else:
                    return self.reply(404, {})
            except ExchangeError as exc:
                error_log.record(self.path.split("?")[0],exc)
                return self.reply(400, dict(error=str(exc), issue=diagnostic(exc)))
            except (ValueError, ConnectionError) as exc:
                error_log.record(self.path.split("?")[0],exc)
                return self.reply(400, dict(error=str(exc)))
            except Exception as exc:
                error_log.record(self.path.split("?")[0],exc)
                return self.reply(500, dict(error="接口数据异常，请检查连接和合约配置"))
            self.reply(200, data)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    host = f"127.0.0.1:{server.server_port}"
    origin = "http://" + host
    url = origin + "/#" + token
    import webview
    stopping = threading.Event()

    def serve():
        server.timeout = 0.5
        while not stopping.is_set():
            server.handle_request()
            READ_BACKOFF.flush_minutes()

    worker = threading.Thread(target=serve, name="SwiftTrade HTTP", daemon=True)
    worker.start()
    try:
        webview.create_window("SwiftTrade", url, width=780, height=820, min_size=(400, 430))
        webview.start(gui="cocoa", private_mode=True)
    finally:
        stopping.set()
        worker.join()
        # Let an already submitted operation finish before closing its sockets.
        with writes:
            session.active[1].market.stopped.set()
            user_stream.stopped.set()
            session.api.trading.close()
            session.api.account_socket.close()
            if session.journal:
                session.journal.close()
        server.server_close()
        READ_BACKOFF.flush_minutes(final=True)


if __name__ == "__main__":
    main()
