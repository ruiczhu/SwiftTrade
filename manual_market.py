"""Public live prices shared by the manual panel and its order checks."""
import json
import threading
from decimal import Decimal

from exchange import diagnostic
from websockets.sync.client import connect

from urllib.parse import quote

BASE = "wss://fstream.binance.com"


class Market:
    def __init__(self, api, symbol):
        self.symbol = symbol
        self.stopped = threading.Event()
        self.api = api
        self.lock = threading.Lock()
        self.values = {}
        self.issues = {}

    def put(self, key, stamp, value, source):
        with self.lock:
            previous = self.values.get(key)
            if not previous or stamp >= previous[0]:
                self.values[key] = (stamp, value, source)

    def depth(self, stamp, bids, asks, source):
        bids, asks = ([(p, q) for p, q in levels if Decimal(q) > 0][:10] for levels in (bids, asks))
        if bids and asks and 0 < Decimal(bids[0][0]) < Decimal(asks[0][0]):
            self.put("depth", stamp, dict(bids=[p for p, _ in bids], asks=[p for p, _ in asks],
                                          bidsQty=[q for _, q in bids], asksQty=[q for _, q in asks]), source)

    def stream(self, path):
        source = "十档盘口" if "@depth" in path else "成交及标记价"
        delay = 2
        while not self.stopped.is_set():
            try:
                with connect(BASE + path, open_timeout=6, close_timeout=1) as ws:
                    with self.lock:
                        self.issues.pop(source, None)
                    while not self.stopped.is_set():
                        try:
                            event = json.loads(ws.recv(timeout=15))["data"]
                        except TimeoutError:
                            continue
                        delay = 2
                        if event["s"] != self.symbol:
                            continue
                        kind = event["e"]
                        if kind == "depthUpdate":
                            self.depth(event["T"], event["b"], event["a"], "WS")
                        elif kind == "aggTrade":
                            self.put("last", event["T"], event["p"], "WS")
                        elif kind == "markPriceUpdate":
                            self.put("mark", event["E"], event["p"], "WS")
            except Exception as exc:
                with self.lock:
                    self.issues[source] = diagnostic(exc)
                self.stopped.wait(delay)
                delay = min(60, delay * 2)

    def snapshot(self):
        now = self.api.now()
        with self.lock:
            values = self.values.copy()
            data = {"issues": self.issues.copy()}
        for key, (stamp, value, source) in values.items():
            age = now - stamp
            if key == "last":
                data.update(last=value, lastTime=stamp)
            elif -1500 <= age < 5000:
                if key == "depth":
                    data.update(value, age=max(0, age), source=source)
                else:
                    data[key] = value
        return data

    def start(self):
        name = quote(self.symbol.lower(), safe="")
        for path in (f"/public/stream?streams={name}@depth10@100ms",
                     f"/market/stream?streams={name}@aggTrade/{name}@markPrice@1s"):
            threading.Thread(target=self.stream, args=(path,), daemon=True).start()
