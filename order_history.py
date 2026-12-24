"""Local per-account order journal. Trading and stream callbacks only enqueue writes."""
import hashlib
import json
import os
import sqlite3
import threading
import time
from contextlib import closing
from datetime import datetime, timedelta
from decimal import Decimal
from queue import Empty, SimpleQueue

from profiles import STORE

DIRECTIONS = ("开多", "平多", "开空", "平空")
WORKING = ("NEW", "PARTIALLY_FILLED")
SESSION_START = time.time_ns() // 1_000_000
PAGE_SIZE = 50


def cutoff(period):
    if period == "session":
        return SESSION_START
    if period in ("today", "week"):
        start = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
        if period == "week":
            start -= timedelta(days=6)
        return int(start.timestamp() * 1000)
    return 0


class OrderHistory:
    def __init__(self, api, directory=STORE):
        self.api = api
        account = hashlib.sha256(api.key.encode()).hexdigest()[:24]
        self.path = directory / f"orders-{account}.sqlite3"
        os.close(os.open(self.path, os.O_CREAT | os.O_RDWR, 0o600))
        self.queue = SimpleQueue()
        self.stopped = threading.Event()
        self.revision = 0
        self.warning = ""
        self.recovery_warning = ""
        self.recover_lock = threading.Lock()
        with closing(sqlite3.connect(self.path)) as db, db:
            db.executescript("""
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS settings(name TEXT PRIMARY KEY, value INTEGER);
                CREATE TABLE IF NOT EXISTS orders(
                    symbol TEXT, oid TEXT, direction TEXT, updated INTEGER, price REAL,
                    terminal INTEGER, traded INTEGER, payload TEXT, PRIMARY KEY(symbol,oid));
                CREATE INDEX IF NOT EXISTS chronological ON orders(symbol,terminal,updated DESC);
                CREATE INDEX IF NOT EXISTS by_side ON orders(symbol,terminal,direction,updated DESC);
                CREATE INDEX IF NOT EXISTS by_price ON orders(symbol,terminal,direction,price DESC);
                CREATE TABLE IF NOT EXISTS links(symbol TEXT, oid TEXT, metadata TEXT,
                    PRIMARY KEY(symbol,oid));
                CREATE TABLE IF NOT EXISTS fills(symbol TEXT, tid TEXT, oid TEXT, stamp INTEGER,
                    quantity TEXT, price TEXT, realized TEXT, commission TEXT, asset TEXT,
                    PRIMARY KEY(symbol,tid));
            """)
            db.execute("INSERT OR IGNORE INTO settings VALUES('start',?)", (SESSION_START,))
            settings = dict(db.execute("SELECT name,value FROM settings"))
            self.start = settings["start"]
            self.gap = settings.get("offline")
            # Leave a conservative checkpoint even if the process dies before
            # the first clean shutdown. Never cross the installation boundary.
            db.execute("INSERT OR REPLACE INTO settings VALUES('offline',?)",
                       (self.gap or self.api.now(),))
        self.worker = threading.Thread(target=self._run, name="Order history", daemon=True)
        self.worker.start()

    def record(self, symbol, row):
        if not self.stopped.is_set():
            self.queue.put(("order", symbol, dict(row)))

    def link(self, symbol, oid, metadata):
        if not self.stopped.is_set():
            self.queue.put(("link", symbol, (str(oid), dict(metadata))))

    def fill(self, event):
        o = event["o"]
        if o.get("x") == "TRADE" and o.get("t") is not None:
            self.queue.put(("fill", o["s"], (str(o["t"]), str(o["i"]), event["T"],
                            o.get("l"), o.get("L"), o.get("rp"), o.get("n"), o.get("N"))))

    @staticmethod
    def _store(db, symbol, row):
        oid = str(row["id"])
        terminal = row["status"] not in WORKING
        previous = db.execute("SELECT terminal,updated,payload FROM orders WHERE symbol=? AND oid=?",
                              (symbol, oid)).fetchone()
        if previous:
            done, stamp, payload = previous
            old = json.loads(payload)
            if ((done and not terminal) or (stamp > row["updated"] and done == terminal)
                    or Decimal(old["filled"]) > Decimal(row["filled"])
                    or (old["status"] == "FILLED" and row["status"] != "FILLED")):
                return
            row["time"] = min(old["time"], row["time"])
            row["timing"] = {**old.get("timing", {}), **row.get("timing", {})}
            if not row.get("priceMatch"):
                row["priceMatch"] = old.get("priceMatch")
        price = row["average"] if Decimal(row["average"] or 0) > 0 else row["price"]
        db.execute("INSERT OR REPLACE INTO orders VALUES(?,?,?,?,?,?,?,?)",
                   (symbol, oid, row["direction"], row["updated"], float(price or 0), terminal,
                    Decimal(row["filled"]) > 0, json.dumps(row)))

    def _write(self, db, job):
        op, symbol, value = job
        if op == "order":
            self._store(db, symbol, value)
        elif op == "fill":
            db.execute("INSERT OR IGNORE INTO fills VALUES(?,?,?,?,?,?,?,?,?)", (symbol, *value))
        elif op == "link":
            oid, meta = value
            previous = db.execute("SELECT metadata FROM links WHERE symbol=? AND oid=?", (symbol, oid)).fetchone()
            if previous:
                meta = {**json.loads(previous[0]), **meta}
            db.execute("INSERT OR REPLACE INTO links VALUES(?,?,?)", (symbol, oid, json.dumps(meta)))
        elif op == "offline":
            db.execute("INSERT OR REPLACE INTO settings VALUES('offline',?)", (value,))

    def _run(self):
        with closing(sqlite3.connect(self.path)) as db:
            next_checkpoint = time.monotonic() + 60
            while True:
                try:
                    jobs = [self.queue.get(timeout=60)]
                except Empty:
                    jobs = []
                try:
                    while len(jobs) < 128:
                        jobs.append(self.queue.get_nowait())
                except Empty:
                    pass
                try:
                    with db:
                        for job in jobs:
                            if job is not None and job[0] != "barrier":
                                try:
                                    self._write(db, job)
                                except (TypeError, ValueError, KeyError, ArithmeticError, sqlite3.IntegrityError) as exc:
                                    self.warning = "个别订单未写入，请检查日志"
                                    self.api.report("本地历史", exc)
                        if time.monotonic() >= next_checkpoint and not self.stopped.is_set():
                            self._write(db, ("offline", None, self.gap or self.api.now()))
                            next_checkpoint = time.monotonic() + 60
                    if jobs:
                        self.revision += 1
                except Exception as exc:
                    self.warning = "本地历史写入失败，请检查日志"
                    self.api.report("本地历史", exc)
                finally:
                    for job in jobs:
                        if job is not None and job[0] == "barrier":
                            job[2].set()
                if None in jobs:
                    return

    def flush(self):
        ready = threading.Event()
        self.queue.put(("barrier", None, ready))
        return ready.wait(5)

    def close(self):
        if not self.stopped.is_set():
            self.stopped.set()
            self.queue.put(("offline", None, self.gap or self.api.now()))
            self.queue.put(None)
            self.worker.join(timeout=5)

    def read(self, symbol, options):
        period = options.get("period", "all")
        offsets = options.get("offsets", [0] * 4)
        column = options.get("column")
        if (not isinstance(offsets, list) or len(offsets) != 4
                or any(type(x) is not int or not 0 <= x <= 2**31 for x in offsets)
                or column is not None and (type(column) is not int or column not in range(4))):
            raise ValueError("分页参数无效")
        where = "symbol=? AND terminal=1"
        if options.get("hideCanceled", True):
            where += " AND traded=1"
        start = cutoff(period)
        by_price = "price DESC," if options.get("byPrice") else ""
        with closing(sqlite3.connect(self.path)) as db:
            db.execute("BEGIN")

            def rows(condition, args, sort, limit, offset=0):
                query = ("SELECT payload,metadata FROM orders LEFT JOIN links USING(symbol,oid) WHERE "
                         + condition + " ORDER BY " + sort + "updated DESC,oid DESC LIMIT ? OFFSET ?")
                return [dict(json.loads(payload), **json.loads(meta or "{}"))
                        for payload, meta in db.execute(query, (*args, limit, offset))]

            recent = rows(where, (symbol,), "", 20)
            where += " AND updated>=?"
            totals = dict(db.execute("SELECT direction,count(*) FROM orders WHERE " + where
                                     + " GROUP BY direction", (symbol, start)))
            counts = [totals.get(d, 0) for d in DIRECTIONS]
            columns = [[] for _ in DIRECTIONS]
            for i, direction in enumerate(DIRECTIONS):
                if (column is None or column == i) and counts[i] > offsets[i]:
                    columns[i] = rows(where + " AND direction=?", (symbol, start, direction),
                                      by_price, PAGE_SIZE, offsets[i])
            return dict(history=recent, counts=counts, columns=columns, warning=self.warning or self.recovery_warning)

    def connection(self, connected, panel):
        if self.stopped.is_set():
            return
        if not connected:
            if self.gap is None:
                self.gap = self.api.now()
                self.queue.put(("offline", None, self.gap))
            return
        if self.gap is not None:
            start, self.gap = self.gap, None
            threading.Thread(target=self._recover, args=(panel, start, self.api.now()),
                             name="History gap", daemon=True).start()

    def _incomplete(self, message, exc=None):
        self.recovery_warning = message
        self.revision += 1
        self.api.report("断线历史核对", exc or ValueError(message))

    def _recover(self, panel, start, end):
        # Only a bounded gap read. Never poll allOrders while the stream is healthy.
        with self.recover_lock:
            if self.stopped.is_set():
                return
            start = max(self.start, start - 2000)
            if start >= end:
                return
            if end - start > 6 * 86400000:
                start = end - 6 * 86400000
                self._incomplete("离线时间较长，历史仅核对最近 6 天")
            try:
                with closing(sqlite3.connect(self.path)) as db:
                    pending = {}
                    for symbol, oid in db.execute(
                            "SELECT symbol,oid FROM orders WHERE terminal=0 AND updated<=?", (end,)):
                        pending.setdefault(symbol, set()).add(oid)
            except sqlite3.Error as exc:
                self._incomplete("离线挂单记录无法读取", exc)
                pending = {}
            # Bound API usage even with many dormant contracts or a flapping link.
            symbols = [panel.symbol] + [s for s in pending if s != panel.symbol]
            budget = 24
            for symbol in symbols:
                if self.stopped.is_set():
                    return
                if budget < 2:
                    self._incomplete("部分离线订单超出核对上限，请核对交易所记录")
                    return
                try:
                    params = dict(symbol=symbol, startTime=start, endTime=end, limit=1000)
                    orders = self.api.call("/fapi/v1/allOrders", params, signed=True)
                    budget -= 1
                    if len(orders) >= 1000:
                        self._incomplete("离线订单较多，历史可能不完整")
                    unresolved = pending.get(symbol, set())
                    for o in orders:
                        self._recover_row(panel, symbol, start, o)
                        unresolved.discard(str(o["orderId"]))
                    if not unresolved or self.stopped.is_set():
                        continue
                    # A resting order created before the gap can finish inside
                    # it. Exclude orders still open before making targeted reads.
                    opens = self.api.call("/fapi/v1/openOrders", dict(symbol=symbol), signed=True)
                    budget -= 1
                    unresolved.difference_update(str(o["orderId"]) for o in opens)
                    for oid in sorted(unresolved):
                        if budget <= 0:
                            self._incomplete("部分离线挂单超出核对上限，请核对交易所记录")
                            return
                        if self.stopped.wait(0.5):
                            return
                        budget -= 1
                        try:
                            order = self.api.call("/fapi/v1/order", dict(symbol=symbol, orderId=oid), signed=True)
                            self._recover_row(panel, symbol, self.start, order)
                        except Exception as exc:
                            self._incomplete("部分离线挂单未能核对", exc)
                            if getattr(exc, "code", None) != -2013:
                                return
                except Exception as exc:
                    self._incomplete("断线期间的历史可能不完整", exc)
                    return

    def _recover_row(self, panel, symbol, start, order):
        stamp = order.get("updateTime") or order["time"]
        if stamp >= start and order["status"] not in WORKING:
            row = panel.order_rows([order])[0]
            row.update(updated=stamp, client=order.get("clientOrderId"), priceMatch=order.get("priceMatch"))
            self.record(symbol, row)
