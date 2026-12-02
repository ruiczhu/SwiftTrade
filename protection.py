"""Persistent per-opening-order lots and exchange-hosted, quantity-based stops."""
import copy
import hashlib
import json
import queue
import sqlite3
import threading
import time
from contextlib import closing
from decimal import Decimal as D, ROUND_CEILING, ROUND_FLOOR
from uuid import uuid4

import error_log
from exchange import ExchangeError
from profiles import STORE

ALGO = "/fapi/v1/algoOrder"
OPEN = "/fapi/v1/openAlgoOrders"
PREFIX = "swift-stop-"


def identifier():
    return uuid4().hex[:24]


def lot_token(oid):
    return hashlib.sha256(oid.encode()).hexdigest()[:12]


def percent(value):
    if value and not (D(0) < D(value) <= 100):
        raise ValueError("止损 ROE 需大于 0 且不超过 100%")
    return value


def group_rows(book):
    groups = {}
    for lot in book["lots"]:
        groups.setdefault(lot["group"], []).append(lot)
    return groups


def apply_fill(book, fill):
    trade = int(fill["id"])
    if trade <= book["cursor"]:
        return
    leg, oid = fill["positionSide"], str(fill["orderId"])
    qty, price = D(fill["qty"]), D(fill["price"])
    lots = book["lots"]
    if leg not in ("LONG", "SHORT"):
        raise ValueError("逐笔仓位需要双向持仓模式")
    if (fill["side"], leg) in (("BUY","LONG"), ("SELL","SHORT")):
        lot = next((r for r in lots if r["id"] == oid), None)
        if lot is None:
            lot = dict(id=oid, leg=leg, qty="0", entry="0", group=oid, roe=book["preset"])
            lots.append(lot)
        old = D(lot["qty"])
        lot.update(qty=str(old+qty), entry=str((old*D(lot["entry"])+qty*price)/(old+qty)))
    else:
        if sum(D(r["qty"]) for r in lots if r["leg"]==leg) < qty:
            raise ValueError("平仓成交超过已知仓位，需重新核对")
        preferred = book["links"].get(oid, [])
        if fill.get("client","").startswith("manual-l"):
            token = fill["client"][8:20]
            preferred = [r["id"] for r in lots if lot_token(r["id"]) == token]
        for lot in sorted(lots, key=lambda r: r["id"] not in preferred):
            if lot["leg"] != leg:
                continue
            take = min(qty, D(lot["qty"]))
            lot["qty"] = str(D(lot["qty"])-take)
            qty -= take
            if not qty:
                break
        book["lots"] = [r for r in lots if D(r["qty"])]
    book["cursor"] = trade


class Protection:
    def __init__(self, api):
        self.api = api
        self.account = hashlib.sha256(api.key.encode()).hexdigest()
        self.path = STORE / "protection.sqlite3"
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("CREATE TABLE IF NOT EXISTS stops(account,symbol,roe,PRIMARY KEY(account,symbol))")
            db.execute("CREATE TABLE IF NOT EXISTS lot_books(account,symbol,data,PRIMARY KEY(account,symbol))")
            self.books = {s: json.loads(data) for s,data in db.execute(
                "SELECT symbol,data FROM lot_books WHERE account=?", (self.account,))}
            for symbol,value in db.execute("SELECT symbol,roe FROM stops WHERE account=?", (self.account,)):
                self.book(symbol)["preset"] = value
            for symbol in self.books:
                self.save(symbol, db)
            db.execute("DELETE FROM stops WHERE account=?", (self.account,))
        self.inbox = queue.Queue()
        self.operation = threading.RLock()
        self.views = {}
        self.selected = set()
        self.specs = {}
        self.ready = set()
        self.connected = False
        self.retry = {}
        self.retry_delay = {}
        self.worker = threading.Thread(target=self.run, daemon=True)
        self.worker.start()

    def book(self, symbol):
        return self.books.setdefault(symbol, dict(preset="", cursor=-1, lots=[], orders={}, links={}))

    def save(self, symbol, db=None):
        if db is None:
            with closing(sqlite3.connect(self.path)) as connection, connection:
                self.save(symbol, connection)
            return
        db.execute("INSERT OR REPLACE INTO lot_books VALUES(?,?,?)",
                   (self.account,symbol,json.dumps(self.books[symbol])))

    def publish(self, symbol, status=""):
        book = self.book(symbol)
        self.views[symbol] = dict(roe=book["preset"], lots=copy.deepcopy(book["lots"]),
            rejected=list(book.get("rejected",{})),orders=copy.deepcopy(book["orders"]),history=copy.deepcopy(book.get("history",[])), status=status, ready=symbol in self.ready)

    def view(self, symbol):
        return self.views.get(symbol, dict(roe="",lots=[],orders={},ready=False,status="等待仓位同步"))

    def notify(self, symbol=None):
        self.inbox.put(("sync", symbol, None))

    def connection(self, connected):
        self.inbox.put(("connection", None, connected))

    def event(self, event):
        o = event.get("o",{})
        if event["e"]=="ORDER_TRADE_UPDATE" and o.get("x")=="TRADE":
            fill = dict(id=o["t"], orderId=o["i"], positionSide=o["ps"], side=o["S"],
                        qty=o["l"], price=o["L"], client=o.get("c",""))
            self.inbox.put(("fill",o["s"],fill))
        elif event["e"]=="ALGO_UPDATE" and str(o.get("caid","")).startswith(PREFIX):
            self.inbox.put(("algo",o["s"],o))
        elif event["e"]=="ACCOUNT_CONFIG_UPDATE" and "ac" in event:
            self.inbox.put(("leverage",event["ac"]["s"],event["ac"]["l"]))

    def bind_close(self,symbol,order_id,lot):
        self.inbox.put(("binding",symbol,(order_id,lot)))

    def configure(self, symbol, value, ids=None, mode="roe", quote=None):
        if mode=="price":
            if not ids or not value or D(value)<=0:
                raise ValueError("请选择仓位并输入正数触发价")
        else:
            percent(value)
        if ids is not None and (not isinstance(ids,list) or not ids or not all(isinstance(i,str) for i in ids)):
            raise ValueError("请选择仓位明细")
        self.inbox.put(("edit",symbol,(value,ids,mode,quote)))
        return dict(self.view(symbol),status="设置中")

    def close(self):
        self.inbox.put(("exit",None,None))
        self.worker.join()

    def algos(self, symbol):
        return self.api.call(OPEN, dict(symbol=symbol), signed=True)

    def cancel(self, order):
        self.api._request(ALGO, dict(algoId=order["algoId"]), method="DELETE", signed=True)

    def recover(self,symbol):
        book = self.book(symbol)
        # Discover accepted requests after a crash/timeout before attempting another write.
        active = {o["clientAlgoId"]:o for o in self.algos(symbol) if o["clientAlgoId"].startswith(PREFIX)}
        for cid,o in list(book["orders"].items()):
            remote = active.pop(cid,None)
            if remote is None:
                try:
                    remote = self.api.call(ALGO, dict(clientAlgoId=cid), signed=True)
                except ExchangeError as exc:
                    if exc.code != -2013:
                        raise
                    if not o.get("missingAt"):
                        o["missingAt"] = time.time()
                        self.save(symbol)
                    if time.time()-o["missingAt"]<15:
                        raise ValueError("止损回执未知，按原条件单编号核对中") from exc
                    self.archive(book,cid,"NOT_FOUND")
                    continue
            self.observe(book,cid,remote)
        for cid,o in active.items():
            # Old close-all stops are replaced only after the baseline is known.
            book["orders"][cid] = dict(group="legacy", members=[], leg=o["positionSide"],
                qty=str(o.get("quantity","0")), price=o["triggerPrice"], algoId=o["algoId"])
        def trades(**params):
            return self.api.call("/fapi/v1/userTrades", dict(symbol=symbol,**params), signed=True)
        if book.get("initialized"):
            while True:
                rows = trades(fromId=book["cursor"]+1,limit=1000)
                for row in sorted(rows,key=lambda r:int(r["id"])):
                    apply_fill(book,row)
                if len(rows)<1000:
                    break
        latest = trades(limit=1)
        cursor = int(latest[-1]["id"]) if latest else -1
        if book.get("initialized") and cursor != book["cursor"]:
            raise ValueError("成交仍在更新，正在重新核对")
        positions = self.api.account_socket.request("v2/account.position",dict(symbol=symbol))
        if trades(limit=1) != latest:
            raise ValueError("持仓核对期间发生成交")
        for leg in ("LONG","SHORT"):
            row = next((p for p in positions if p["positionSide"]==leg),{})
            total = abs(D(row.get("positionAmt","0")))
            known = sum(D(r["qty"]) for r in book["lots"] if r["leg"]==leg)
            if known != total:
                if known and (total < known or book.get("initialized")):
                    raise ValueError("交易所持仓与逐笔记录不符，暂停调整止损")
                if total > known:
                    oid = "baseline-"+identifier()
                    book["lots"].insert(0,dict(id=oid,leg=leg,qty=str(total-known),entry=row["entryPrice"],
                        group=oid,roe=book["preset"] if any(o["group"]=="legacy" and o["leg"]==leg for o in book["orders"].values()) else ""))
        book.update(cursor=cursor,initialized=True)
        self.specs[symbol] = (self.api.price_tick(symbol),D(self.api.call("/fapi/v1/symbolConfig",
                              dict(symbol=symbol),signed=True)[0]["leverage"]))
        self.ready.add(symbol)
        self.save(symbol)

    def observe(self,book,cid,remote):
        o = book["orders"][cid]
        actual = remote.get("actualOrderId")
        if actual and str(actual)!="0":
            book["links"][str(actual)] = o["members"]
        status = remote.get("algoStatus")
        if status in ("CANCELED","EXPIRED","REJECTED","FINISHED"):
            self.archive(book,cid,status)
        else:
            o.update(algoId=remote["algoId"],status=status)

    def update(self,symbol):
        book = self.book(symbol)
        groups = group_rows(book)
        rejected = book.setdefault("rejected",{})
        errors = []
        tick,lev = self.specs[symbol]
        wanted = {}
        legacy = []
        for group,rows in groups.items():
            fixed = rows[0].get("stopPrice")
            if not fixed and not rows[0]["roe"]:
                continue
            leg = rows[0]["leg"]
            qty = sum(D(r["qty"]) for r in rows)
            avg = sum(D(r["qty"])*D(r["entry"]) for r in rows)/qty
            if fixed:
                price = D(fixed)
            else:
                fraction = D(rows[0]["roe"])/(100*lev)
                raw = avg*(1-fraction if leg=="LONG" else 1+fraction)
                price = (raw/tick).to_integral_value(rounding=ROUND_CEILING if leg=="LONG" else ROUND_FLOOR)*tick
            if price <= 0:
                raise ValueError("止损触发价必须大于零")
            wanted[group] = (qty,price,leg,[r["id"] for r in rows])
        # Replace stale quantities first; never leave overlapping groups marked confirmed.
        for cid,o in list(book["orders"].items()):
            if o.get("status") in ("TRIGGERING","TRIGGERED"):
                raise ValueError("止损已触发，等待成交核对")
            if o["group"]=="legacy":
                legacy.append((cid,o))
                continue
            target = wanted.get(o["group"])
            if target and D(o["qty"])==target[0] and D(o["price"])==target[1] and o.get("algoId"):
                del wanted[o["group"]]
                continue
            self.cancel(o)
            self.archive(book,cid,"CANCELED")
            self.save(symbol)
            self.publish(symbol,"更换止损中")
        for group,(qty,price,leg,members) in wanted.items():
            signature = [str(qty.normalize()),str(price.normalize()),leg]
            previous = rejected.get(group)
            if previous and previous["target"]==signature:
                errors.append(previous["reason"])
                continue
            cid = PREFIX+identifier()
            order = dict(group=group,qty=format(qty,"f"),price=format(price,"f"),leg=leg,members=members)
            book["orders"][cid] = order
            self.save(symbol)
            try:
                ack = self.api._request(ALGO,dict(algoType="CONDITIONAL",type="STOP_MARKET",symbol=symbol,
                    positionSide=leg,side="SELL" if leg=="LONG" else "BUY", quantity=order["qty"],
                    workingType="MARK_PRICE",triggerPrice=order["price"],clientAlgoId=cid),method="POST",signed=True)
            except ExchangeError as exc:
                if exc.status!=400 or exc.code in (-1006,-1007,-1021):
                    raise
                self.archive(book,cid,"REJECTED")
                rejected[group] = dict(target=signature,reason=str(exc))
                self.save(symbol)
                errors.append(str(exc))
                continue
            self.observe(book,cid,ack)
            rejected.pop(group,None)
            self.save(symbol)
            if ack.get("algoStatus")!="NEW":
                raise ValueError("条件单状态待核对")
        for cid,o in legacy:
            remaining = [r for r in book["lots"] if r["leg"]==o["leg"]]
            if remaining and (errors or any(not (r["roe"] or r.get("stopPrice")) for r in remaining)):
                self.publish(symbol,"已有旧版整仓止损 · "+(errors[0] if errors else "为剩余仓位设置百分比后迁移"))
                return
            self.cancel(o)
            self.archive(book,cid,"CANCELED")
            self.save(symbol)
        self.publish(symbol,"止损被拒 · "+errors[0] if errors else "")

    def archive(self,book,cid,status):
        o = book["orders"].pop(cid)
        history = book.setdefault("history",[])
        history.insert(0,dict(o,status=status,cid=cid))
        del history[20:]

    def run(self):
        dirty = set()
        while True:
            try:
                kind,symbol,data = self.inbox.get(timeout=.25 if self.retry else None)
            except queue.Empty:
                kind,symbol,data = "timer",None,None
            if kind=="exit":
                return
            if kind=="connection":
                self.connected = data
                self.ready.clear()
                dirty.update(self.books)
                for s in self.books:
                    self.publish(s,"等待仓位同步")
            elif kind=="sync":
                targets = [symbol] if symbol else list(self.books)
                self.ready.difference_update(targets)
                self.selected.update(targets)
                for target in targets:
                    self.book(target).pop("rejected",None)
                    self.retry.pop(target,None)
                dirty.update(targets)
            elif symbol:
                if symbol not in self.books and symbol not in self.selected and kind!="edit":
                    continue
                book = self.book(symbol)
                try:
                    if kind=="binding":
                        order_id, lot = data
                        book["links"][order_id] = [lot]
                    elif kind=="edit":
                        value,ids,mode,quote = data
                        if ids is None:
                            book["preset"] = value
                        else:
                            rows = [r for r in book["lots"] if r["id"] in ids]
                            if (symbol not in self.ready or len(rows)!=len(ids) or len({r["leg"] for r in rows})!=1):
                                raise ValueError("选中的仓位已变化，请重新选择")
                            if mode=="price":
                                mark = quote().get("mark")
                                if not mark:
                                    raise ValueError("等待最新标记价后再设置")
                                price = D(value)
                                if price % self.specs[symbol][0]:
                                    raise ValueError(f"触发价须符合价格步长 {self.specs[symbol][0]}")
                                long = rows[0]["leg"]=="LONG"
                                if (long and price>=D(mark)) or (not long and price<=D(mark)):
                                    raise ValueError(f"{'多仓触发价须低于' if long else '空仓触发价须高于'}标记价 {mark}")
                            previous = {r["group"] for r in rows}
                            complete = len(previous)==1 and all(r["id"] in ids for r in book["lots"] if r["group"] in previous)
                            group = rows[0]["group"] if complete else identifier()
                            for prior in previous:
                                book.get("rejected",{}).pop(prior,None)
                            for row in rows:
                                row.update(group=group,roe=value if mode=="roe" else "",stopPrice=value if mode=="price" else "")
                    elif kind=="leverage" and symbol in self.specs:
                        self.specs[symbol] = self.specs[symbol][0],D(data)
                    elif kind=="fill" and symbol not in self.ready and not book.get("initialized"):
                        if (data["side"],data["positionSide"]) in (("BUY","LONG"),("SELL","SHORT")):
                            apply_fill(book,data)
                    elif kind=="fill" and symbol in self.ready:
                        # Triggered children may arrive before the algo event. Recover the
                        # exchange child ID before allocating an otherwise ambiguous close.
                        if data["client"] in book["orders"]:
                            book["links"][str(data["orderId"])] = book["orders"][data["client"]]["members"]
                        closing = (data["side"],data["positionSide"]) in (("SELL","LONG"),("BUY","SHORT"))
                        if closing and book["orders"] and str(data["orderId"]) not in book["links"] and not data["client"].startswith("manual-"):
                            self.ready.discard(symbol)
                        else:
                            apply_fill(book,data)
                    elif kind=="algo":
                        if data.get("caid") in book["orders"] and data.get("X")!="NEW":
                            self.ready.discard(symbol)
                    self.save(symbol)
                    self.publish(symbol,"同步中" if self.connected else "账户推送未连接")
                    dirty.add(symbol)
                except Exception as exc:
                    error_log.record(f"止损 {symbol} {kind}",exc)
                    self.publish(symbol,str(exc))
                    if kind=="fill":
                        self.ready.discard(symbol)
                        dirty.add(symbol)
            if not self.connected or not self.inbox.empty():
                continue
            for s in list(dirty):
                if self.retry.get(s,0)>time.monotonic():
                    continue
                try:
                    with self.operation:
                        if s not in self.ready:
                            self.recover(s)
                        if not self.inbox.empty():
                            continue
                        self.update(s)
                    dirty.discard(s)
                    self.retry.pop(s,None)
                    self.retry_delay.pop(s,None)
                except Exception as exc:
                    self.ready.discard(s)
                    error_log.record(f"止损核对 {s}",exc)
                    self.publish(s,"止损待核对 · "+str(exc))
                    delay = self.retry_delay.get(s,1)
                    self.retry[s] = time.monotonic()+delay
                    self.retry_delay[s] = min(60,delay*2)
