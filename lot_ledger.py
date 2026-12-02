"""Local per-order position details."""
import copy
import hashlib
import json
import queue
import sqlite3
import threading
import time
from contextlib import closing
from decimal import Decimal as D
from uuid import uuid4

import error_log
from profiles import STORE



def identifier():
    return uuid4().hex[:24]


def lot_token(oid):
    return hashlib.sha256(oid.encode()).hexdigest()[:12]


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
            lot = dict(id=oid, leg=leg, qty="0", entry="0")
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


class LotLedger:
    def __init__(self, api):
        self.api = api
        self.account = hashlib.sha256(api.key.encode()).hexdigest()
        self.path = STORE / "protection.sqlite3"
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("CREATE TABLE IF NOT EXISTS lot_books(account,symbol,data,PRIMARY KEY(account,symbol))")
            self.books = {s: json.loads(data) for s,data in db.execute(
                "SELECT symbol,data FROM lot_books WHERE account=?", (self.account,))}
        self.inbox = queue.Queue()
        self.operation = threading.RLock()
        self.views = {}
        self.selected = set()
        self.ready = set()
        self.connected = False
        self.retry = {}
        self.retry_delay = {}
        self.worker = threading.Thread(target=self.run, daemon=True)
        self.worker.start()

    def book(self, symbol):
        return self.books.setdefault(symbol, dict(cursor=-1,lots=[],links={}))

    def save(self, symbol, db=None):
        if db is None:
            with closing(sqlite3.connect(self.path)) as connection, connection:
                self.save(symbol, connection)
            return
        db.execute("INSERT OR REPLACE INTO lot_books VALUES(?,?,?)",
                   (self.account,symbol,json.dumps(self.books[symbol])))

    def publish(self, symbol, status=""):
        book = self.book(symbol)
        self.views[symbol] = dict(lots=copy.deepcopy(book["lots"]),ready=symbol in self.ready,status=status)

    def view(self, symbol):
        return self.views.get(symbol, dict(lots=[],ready=False,status="等待仓位同步"))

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
    def bind_close(self,symbol,order_id,lot):
        self.inbox.put(("binding",symbol,(order_id,lot)))

    def close(self):
        self.inbox.put(("exit",None,None))
        self.worker.join()

    def recover(self,symbol):
        book = self.book(symbol)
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
        if book.get("initialized") and cursor > book["cursor"]:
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
                    raise ValueError("交易所持仓与逐笔记录不符，等待重新核对")
                if total > known:
                    oid = "baseline-"+identifier()
                    book["lots"].insert(0,dict(id=oid,leg=leg,qty=str(total-known),entry=row["entryPrice"]))
        book.update(cursor=max(cursor,book["cursor"]),initialized=True)
        self.ready.add(symbol)
        self.save(symbol)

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
                    self.book(target)
                    self.retry.pop(target,None)
                dirty.update(targets)
            elif symbol:
                if symbol not in self.books and symbol not in self.selected:
                    continue
                book = self.book(symbol)
                try:
                    if kind=="binding":
                        order_id, lot = data
                        book["links"][order_id] = [lot]
                    elif kind=="fill" and symbol not in self.ready and not book.get("initialized"):
                        if (data["side"],data["positionSide"]) in (("BUY","LONG"),("SELL","SHORT")):
                            apply_fill(book,data)
                    elif kind=="fill" and symbol in self.ready:
                        apply_fill(book,data)
                    self.save(symbol)
                    self.publish(symbol,"同步中" if self.connected else "账户推送未连接")
                    dirty.add(symbol)
                except Exception as exc:
                    error_log.record(f"仓位 {symbol} {kind}",exc)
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
                        self.publish(s)
                    dirty.discard(s)
                    self.retry.pop(s,None)
                    self.retry_delay.pop(s,None)
                except Exception as exc:
                    self.ready.discard(s)
                    error_log.record(f"仓位核对 {s}",exc)
                    self.publish(s,"仓位明细待核对 · "+str(exc))
                    delay = self.retry_delay.get(s,1)
                    self.retry[s] = time.monotonic()+delay
                    self.retry_delay[s] = min(60,delay*2)
