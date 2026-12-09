"""Public live prices shared by the manual panel and its order checks."""
from collections import deque
import json
import error_log
import threading
from decimal import Decimal

from exchange import diagnostic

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
        self.pings = {}
        self.samples = deque(maxlen=121)
        self.flow = {}

    def put(self, key, stamp, value, source):
        with self.lock:
            previous = self.values.get(key)
            if not previous or stamp >= previous[0]:
                self.values[key] = (stamp, value, source)

    def indicators(self, stamp, mid):
        second = stamp // 1000
        with self.lock:
            if self.samples and self.samples[-1][0] == second:
                self.samples[-1] = (second, mid)
                return
            self.samples.append((second, mid))
            self.flow = {k:v for k,v in self.flow.items() if k >= second-120}
            mids = dict(self.samples)
            if second-3 not in mids:
                self.values.pop("lights",None)
                return
            change = 100*(mid/mids[second-3]-1)
            past = sorted(abs(100*(v/mids[t-3]-1)) for t,v in self.samples if t<second-3 and t-3 in mids)
            recent = [self.flow.get(t,(0,0)) for t in range(second-3,second)]
            buy = sum(v[0] for v in recent)
            volume = sum(sum(v) for v in recent)
            baseline = sum(sum(v) for t,v in self.flow.items() if t<second-3)
            elapsed = second-self.samples[0][0]-3
            limit = max(0.02,past[int(.95*(len(past)-1))]) if len(past)>=30 else None
            ratio = volume/(3*baseline/elapsed) if elapsed>=30 and baseline else 0
            self.values["lights"] = (stamp,dict(change=change,limit=limit,buy=buy/volume if volume else None,
                                                volumeRatio=ratio),"WS")

    def depth(self, stamp, bids, asks, source):
        bids, asks = ([(p, q) for p, q in levels if Decimal(q) > 0][:10] for levels in (bids, asks))
        if bids and asks and 0 < Decimal(bids[0][0]) < Decimal(asks[0][0]):
            self.indicators(stamp,(float(bids[0][0])+float(asks[0][0]))/2)
            self.put("depth", stamp, dict(bids=[p for p, _ in bids], asks=[p for p, _ in asks],
                                          bidsQty=[q for _, q in bids], asksQty=[q for _, q in asks]), source)

    def stream(self, path):
        source = "十档盘口" if "@depth" in path else "成交及标记价"
        delay = 2
        while not self.stopped.is_set():
            try:
                with self.api.websocket(BASE + path, channel=source, open_timeout=6, close_timeout=1) as ws:
                    with self.lock:
                        self.issues.pop(source, None)
                    while not self.stopped.is_set():
                        try:
                            event = json.loads(ws.recv(timeout=15))["data"]
                        except TimeoutError:
                            if "@depth" in path:
                                raise TimeoutError("连续 15 秒未收到盘口，重新连接")
                            continue
                        delay = 2
                        if event["s"] != self.symbol:
                            continue
                        if ws.latency:
                            with self.lock:
                                self.pings[source] = round(ws.latency * 1000)
                        kind = event["e"]
                        if kind == "depthUpdate":
                            self.depth(event["T"], event["b"], event["a"], "WS")
                        elif kind == "aggTrade":
                            with self.lock:
                                bucket = self.flow.setdefault(event["T"]//1000,[0.,0.])
                                bucket[int(event["m"])] += float(event["p"])*float(event["q"])
                            self.put("last", event["T"], event["p"], "WS")
                        elif kind == "markPriceUpdate":
                            self.put("mark", event["E"], event["p"], "WS")
            except Exception as exc:
                with self.lock:
                    error_log.record(source,exc)
                    self.pings.pop(source, None)
                    self.issues[source] = diagnostic(exc)
                    self.flow.clear()
                    self.samples.clear()
                    self.values.pop("lights",None)
                self.stopped.wait(delay)
                delay = min(60, delay * 2)

    def snapshot(self):
        now = self.api.now()
        with self.lock:
            values = self.values.copy()
            data = {"issues": self.issues.copy(), "marketPing": max(self.pings.values()) if len(self.pings) == 2 else None}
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
