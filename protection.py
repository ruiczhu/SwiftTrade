"""Exchange-hosted stops for hedge positions, scoped to the active API account."""
import hashlib
import sqlite3
import threading
import time
from exchange import ExchangeError
from decimal import Decimal as D, ROUND_CEILING, ROUND_FLOOR
from uuid import uuid4

from profiles import STORE

ALGO = "/fapi/v1/algoOrder"
OPEN = "/fapi/v1/openAlgoOrders"
PREFIX = "swift-stop-"


class Protection:
    def __init__(self, api):
        self.api = api
        self.account = hashlib.sha256(api.key.encode()).hexdigest()
        self.path = STORE / "protection.sqlite3"
        with sqlite3.connect(self.path) as db:
            db.execute("CREATE TABLE IF NOT EXISTS stops(account, symbol, roe, PRIMARY KEY(account,symbol))")
            self.settings = dict(db.execute("SELECT symbol,roe FROM stops WHERE account=?", (self.account,)))
        self.views = {}
        self.pending = set()
        self.positions = {}
        self.condition = threading.Condition()
        self.operation = threading.RLock()
        self.closed = False
        self.worker = threading.Thread(target=self.run, daemon=True)
        self.worker.start()
        self.notify()

    def notify(self, symbol=None):
        with self.condition:
            targets = list(self.settings) if symbol is None else [symbol]
            for key in targets:
                if key in self.settings:
                    self.pending.add(key)
            self.condition.notify()

    def event(self, event):
        if event["e"] == "ACCOUNT_UPDATE":
            for p in event["a"].get("P", []):
                key = (p["s"], p["ps"])
                value = (p["pa"], p["ep"])
                if self.positions.get(key) != value:
                    self.positions[key] = value
                    self.notify(p["s"])
        elif event["e"] == "ACCOUNT_CONFIG_UPDATE" and "ac" in event:
            self.notify(event["ac"]["s"])
        elif event["e"] == "ALGO_UPDATE":
            order = event.get("o", {})
            if str(order.get("caid","")).startswith(PREFIX):
                self.notify(order.get("s"))

    def close(self):
        with self.condition:
            self.closed = True
            self.condition.notify()
        self.worker.join()

    def run(self):
        while True:
            with self.condition:
                self.condition.wait_for(lambda: self.pending or self.closed)
                if self.closed:
                    return
                symbol = self.pending.pop()
            with self.operation:
                if symbol in self.settings:
                    self.update(symbol)

    def configure(self, symbol, value):
        if value and not (D("0") < D(value) <= 100):
            raise ValueError("止损 ROE 需大于 0 且不超过 100%")
        with self.operation:
            with sqlite3.connect(self.path) as db:
                db.execute("INSERT OR REPLACE INTO stops VALUES(?,?,?)",(self.account,symbol,value))
            with self.condition:
                self.settings[symbol] = value
            self.update(symbol)
        return self.view(symbol)

    def view(self, symbol):
        with self.condition:
            return dict(roe=self.settings.get(symbol,""), **self.views.get(symbol,{"status":"","prices":{}}))

    def status(self, symbol, status, prices, stages=None):
        with self.condition:
            previous = self.views.get(symbol,{})
            last = dict(previous.get("last", {}))
            for leg, price in prices.items():
                last[leg] = dict(price=price, at=int(time.time()))
            self.views[symbol] = dict(status=status, prices=prices.copy(), stages=dict(stages or {}), last=last)

    def algos(self, symbol):
        return self.api.call(OPEN, dict(symbol=symbol), signed=True)

    def cancel(self, order):
        self.api._request(ALGO, dict(algoId=order["algoId"]), method="DELETE", signed=True)

    def update(self, symbol):
        prices = {}
        stages = {}
        submitting = None
        self.status(symbol, "更新中", prices)
        try:
            value = self.settings[symbol]
            orders = [o for o in self.algos(symbol) if o["clientAlgoId"].startswith(PREFIX)]
            targets = {}
            if value:
                rows = self.api.account_socket.request("v2/account.position", dict(symbol=symbol))
                positions = [p for p in rows if D(p["positionAmt"])]
                if any(p["positionSide"] not in ("LONG","SHORT") for p in positions):
                    raise ValueError("需要双向持仓模式")
                if positions:
                    config = self.api.call("/fapi/v1/symbolConfig",dict(symbol=symbol),signed=True)[0]
                    fraction = D(value) / (100 * D(config["leverage"]))
                    tick = self.api.price_tick(symbol)
                    for p in positions:
                        long = p["positionSide"] == "LONG"
                        raw = D(p["entryPrice"]) * (1-fraction if long else 1+fraction)
                        trigger = (raw/tick).to_integral_value(rounding=ROUND_CEILING if long else ROUND_FLOOR)*tick
                        if trigger <= 0:
                            raise ValueError("触发价必须大于零")
                        targets[p["positionSide"]] = trigger
            for o in orders:
                leg = o["positionSide"]
                if leg in targets and leg not in prices and D(o["triggerPrice"]) == targets[leg]:
                    prices[leg] = o["triggerPrice"]
                else:
                    self.cancel(o)
                    stages[leg] = "updating"
                    self.status(symbol,"更新中",prices,stages)
            for leg, target in targets.items():
                if leg in prices:
                    continue
                params = dict(algoType="CONDITIONAL",type="STOP_MARKET",symbol=symbol,
                              positionSide=leg,side="SELL" if leg=="LONG" else "BUY",
                              closePosition="true",workingType="MARK_PRICE",triggerPrice=format(target,"f"),
                              clientAlgoId=PREFIX+uuid4().hex[:24])
                submitting = leg
                ack = self.api._request(ALGO, params, method="POST", signed=True)
                if ack.get("algoStatus") != "NEW":
                    raise ValueError("条件单状态待核对")
                prices[leg] = ack["triggerPrice"]
                submitting = None
                stages[leg] = "confirmed"
                self.status(symbol,"更新中",prices,stages)
            if not value:
                with sqlite3.connect(self.path) as db:
                    db.execute("DELETE FROM stops WHERE account=? AND symbol=?",(self.account,symbol))
                with self.condition:
                    self.settings.pop(symbol,None)
            self.status(symbol, "", prices)
        except Exception as exc:
            if submitting and isinstance(exc, ExchangeError) and 400 <= exc.status < 500 and exc.code not in (-1006,-1007):
                stages[submitting] = "missing"
            self.status(symbol, "保护待确认 · "+str(exc), prices, stages)
