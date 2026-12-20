"""Per-account journal for exchange-hosted exit orders and client-side OCO."""

import hashlib
import json
import re
import threading
import time
from decimal import Decimal as D, ROUND_CEILING, ROUND_FLOOR
from queue import SimpleQueue
from uuid import uuid4

import error_log
from exchange import ExchangeError
from profiles import STORE


def rates(tp, sl):
    result = []
    for value in (tp, sl):
        try:
            raw = str(value or 0)
            if not re.fullmatch(r"(?:[0-9]{1,5}(?:\.[0-9]{0,12})?|\.[0-9]{1,12})", raw):
                raise ValueError
            n = D(raw)
            if not n.is_finite() or n < 0:
                raise ValueError
        except (ArithmeticError, ValueError):
            raise ValueError("请输入有效的非负保护百分比") from None
        result.append(format(n, "f"))
    return result


def trigger(fill, rate, leg, kind, tick):
    long = leg == "LONG"
    up = long == (kind == "tp")
    price = D(fill) * (1 + (1 if up else -1) * D(rate) / 100)
    # A long stop rounds up (earlier exit), a short stop rounds down.
    rounded = (price / D(tick)).to_integral_value(
        rounding=ROUND_CEILING if long else ROUND_FLOOR
    ) * D(tick)
    if kind == "sl" and (rounded - D(fill)) * (1 if up else -1) <= 0:
        rounded += D(tick) if up else -D(tick)
    if rounded <= 0 or (rounded - D(fill)) * (1 if up else -1) <= 0:
        raise ValueError("保护距离小于有效价格档位")
    return format(rounded, "f")


class Protection:
    def __init__(self, api):
        self.api = api
        self.path = STORE / (
            "protection-" + hashlib.sha256(api.key.encode()).hexdigest()[:24] + ".json"
        )
        journal = json.loads(self.path.read_text()) if self.path.exists() else {}
        self.groups = journal.get("groups", journal)
        self.deferred = journal.get("deferred", {})
        self.lock = threading.RLock()
        self.queue = SimpleQueue()
        self.on_terminal = None
        self.published = self.build_rows()
        self.revision = 0
        threading.Thread(target=self.run, daemon=True).start()

    def save(self):
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(dict(groups=self.groups, deferred=self.deferred)))
        tmp.replace(self.path)
        self.published = self.build_rows()
        self.revision += 1

    def register(self, cid, symbol, leg, tick, percentages):
        if any(map(D, percentages)):
            with self.lock:
                self.groups[cid] = dict(
                    symbol=symbol,
                    leg=leg,
                    tick=str(tick),
                    rates=percentages,
                    time=time.time_ns() // 1000000,
                    children={},
                    qty=None,
                )
                self.save()

    def discard(self, cid):
        with self.lock:
            if cid in self.groups:
                del self.groups[cid]
                self.save()

    def request(self, path, method, **params):
        return self.api._request("/fapi/v1/" + path, params, method=method, signed=True)

    def arm(self, group):
        if (D(group["qty"]) <= 0 or group.get("retiring") or group.get("finished")
                or group.get("stopping")):
            return
        for kind, rate in zip(("sl", "tp"), reversed(group["rates"])):
            if not D(rate) or kind in group["children"]:
                continue
            price = trigger(group["price"], rate, group["leg"], kind, group["tick"])
            cid = "protect-" + uuid4().hex[:24]
            child = dict(
                client=cid,
                price=price,
                id=None,
                quantity=group["qty"],
                time=time.time_ns() // 1000000,
            )
            group["children"][kind] = child
            self.save()  # Journal before sending. An ambiguous write must never be replayed.
            params = dict(
                symbol=group["symbol"],
                side="SELL" if group["leg"] == "LONG" else "BUY",
                positionSide=group["leg"],
                quantity=group["qty"],
            )
            try:
                if kind == "tp":
                    result = self.api.write(
                        "POST",
                        dict(
                            params,
                            type="LIMIT",
                            timeInForce="GTC",
                            price=price,
                            newClientOrderId=cid,
                        ),
                    )
                    child["id"] = str(result["orderId"])
                else:
                    result = self.request(
                        "algoOrder",
                        "POST",
                        **params,
                        algoType="CONDITIONAL",
                        type="STOP_MARKET",
                        triggerPrice=price,
                        clientAlgoId=cid,
                    )
                    child["id"] = str(result["algoId"])
            except (ExchangeError, ValueError) as exc:
                if isinstance(exc, ValueError) or (
                    exc.status < 500 and exc.code not in (-1006, -1007)
                ):
                    del group["children"][kind]
                    self.save()
                raise
            self.save()
            error_log.logger.info(
                "保护单 %s %s %s 价格 %s 数量 %s",
                group["symbol"],
                group["parent"],
                kind,
                price,
                group["qty"],
            )

    def account_fill(self, group, child, cumulative):
        cumulative = D(cumulative or 0)
        seen = D(child.get("filled", "0"))
        if cumulative <= seen:
            return False
        group["qty"] = str(max(D(0), D(group["qty"]) - (cumulative - seen)))
        child["filled"] = str(cumulative)
        self.save()
        return True

    def cancel_children(self, group, finished=None, only=None):
        for kind, child in list(group["children"].items()):
            if only and kind != only:
                continue
            if kind != finished:
                try:
                    if kind == "tp":
                        result = self.api.cancel(group["symbol"], child["client"])
                    elif child.get("actual"):
                        result = self.api.write(
                            "DELETE",
                            dict(symbol=group["symbol"], orderId=int(child["actual"])),
                        )
                    else:
                        result = self.request(
                            "algoOrder", "DELETE", clientAlgoId=child["client"]
                        )
                    self.account_fill(group, child, result.get("executedQty"))
                except ExchangeError as exc:
                    if exc.code not in (-2011, -2013):
                        raise
                    # A fill may beat the cancel. Verify its final status and quantity.
                    if kind == "sl" and not child.get("actual"):
                        order = self.api.call(
                            "/fapi/v1/algoOrder",
                            dict(clientAlgoId=child["client"]),
                            signed=True,
                        )
                        if order.get("actualOrderId") not in (None, "", 0, "0"):
                            child["actual"] = str(order["actualOrderId"])
                        elif order["algoStatus"] not in (
                            "CANCELED",
                            "EXPIRED",
                            "REJECTED",
                        ):
                            raise
                    if kind == "tp" or child.get("actual"):
                        query = (
                            dict(origClientOrderId=child["client"])
                            if kind == "tp"
                            else dict(orderId=int(child["actual"]))
                        )
                        order = self.api.call(
                            "/fapi/v1/order",
                            dict(symbol=group["symbol"], **query),
                            signed=True,
                        )
                        if order["status"] in ("NEW", "PARTIALLY_FILLED"):
                            raise
                        self.account_fill(group, child, order["executedQty"])
                        result = order
                if kind == "tp" and getattr(self, "on_terminal", None) and result.get("status") in (
                    "CANCELED", "FILLED", "EXPIRED", "EXPIRED_IN_MATCH", "REJECTED"
                ):
                    self.on_terminal(group["symbol"], result)
            del group["children"][kind]
            self.save()

    def rows(self, symbol):
        # History polling must not wait for network I/O under the worker lock.
        return [dict(row) for pair, row in self.published if pair == symbol]

    def build_rows(self):
        return [
            (g["symbol"], dict(
                id=("algo:" if kind == "sl" else "") + str(c["id"]),
                group=cid,
                entry=g["price"],
                groupTime=max(
                    ch.get("time", g["time"]) for ch in g["children"].values()
                ),
                kind=kind,
                time=c.get("time", g["time"]),
                direction="平多" if g["leg"] == "LONG" else "平空",
                quantity=c.get("quantity", g["qty"]),
                price=c["price"],
                average="0",
                filled=c.get("filled", "0"),
                status="NEW",
            ))
            for cid, g in self.groups.items()
            for kind, c in g["children"].items()
            if c["id"]
        ]

    def resize(self, symbol, leg, quantity=None):
        """Consume protected lots FIFO; retain protection for any remaining lot."""
        with self.lock:
            for cid, g in sorted(
                list(self.groups.items()), key=lambda item: item[1]["time"]
            ):
                if g["symbol"] != symbol or g["leg"] != leg or g["qty"] is None:
                    continue
                if quantity is not None and quantity <= 0:
                    break
                self.cancel_children(g)
                size = D(g["qty"])
                take = size if quantity is None else min(size, quantity)
                if quantity is not None:
                    quantity -= take
                if take == size:
                    self.discard(cid)
                else:
                    g["qty"] = format(size - take, "f")
                    self.save()
                    self.arm(g)

    def plan_close(self, symbol, leg, quantity, client, capacity):
        """Send first only when both the existing exits and new close fit the live leg."""
        with self.lock:
            lots = {
                cid: g
                for cid, g in self.groups.items()
                if g["symbol"] == symbol and g["leg"] == leg and g["qty"] is not None
            }
            if not lots:
                return False
            exposure = sum(
                max(
                    D(g["qty"]),
                    sum(
                        D(c.get("quantity", g["qty"])) - D(c.get("filled", "0"))
                        for c in g["children"].values()
                    ),
                )
                for g in lots.values()
            )
            waiting = sum(
                D(d["remaining"])
                for d in self.deferred.values()
                if d["symbol"] == symbol and d["leg"] == leg
            )
            if capacity is not None and quantity + exposure + waiting <= capacity:
                self.deferred[client] = dict(
                    symbol=symbol, leg=leg, remaining=str(quantity), lots=list(lots)
                )
                self.save()
                return True
            self.reserve_close(symbol, leg, quantity, client)
            return False

    def accepted_close(self, client, status, filled):
        intent = self.deferred.get(client)
        if intent is None:
            return
        remaining = D(intent["remaining"])
        if status not in ("NEW", "PARTIALLY_FILLED"):
            reserved = sum(
                D(g.get("reserved", {}).get(client, "0")) for g in self.groups.values()
            )
            remaining = min(remaining, max(D(0), D(filled) - reserved))
        if remaining:
            self.reserve_close(intent["symbol"], intent["leg"], remaining, client)
        del self.deferred[client]
        self.save()

    def reserve_close(self, symbol, leg, quantity, client):
        with self.lock:
            for cid, g in sorted(self.groups.items(), key=lambda item: item[1]["time"]):
                if (
                    g["symbol"] != symbol
                    or g["leg"] != leg
                    or not g["qty"]
                    or not D(g["qty"])
                ):
                    continue
                intent = self.deferred.get(client)
                if intent and (
                    cid not in intent["lots"] or client in g.get("reserved", {})
                ):
                    continue
                self.cancel_children(g)
                size = D(g["qty"])
                take = min(size, quantity)
                g.setdefault("reserved", {})[client] = str(take)
                g["qty"] = str(size - take)
                if intent:
                    intent["remaining"] = str(D(intent["remaining"]) - take)
                self.save()
                self.arm(g)
                quantity -= take
                if quantity <= 0:
                    break

    def settle_close(self, client, filled):
        with self.lock:
            if client in self.deferred:
                self.accepted_close(client, "CANCELED", filled)
            for cid, g in sorted(
                list(self.groups.items()), key=lambda item: item[1]["time"]
            ):
                if client not in g.get("reserved", {}):
                    continue
                reserved = D(g["reserved"][client])
                used = min(filled, reserved)
                filled -= used
                if reserved > used:
                    self.cancel_children(g)
                del g["reserved"][client]
                g["qty"] = str(D(g["qty"]) + reserved - used)
                self.save()
                if D(g["qty"]) and reserved > used:
                    self.arm(g)
                elif not D(g["qty"]) and not g["reserved"]:
                    self.discard(cid)

    def cancel_group(self, cid, symbol):
        with self.lock:
            g = self.groups.get(cid)
            if not g or g["symbol"] != symbol:
                raise ValueError("保护单已结束")
            g["retiring"] = True
            self.save()
            self.cancel_children(g)
            self.discard(cid)

    def retire_flat(self, symbol, leg, stamp):
        # Journal the whole leg first. A failed DELETE must not leave other
        # lots active or allow a reconnect to recreate their exits.
        lots = [(cid, g) for cid, g in self.groups.items()
                if g["symbol"] == symbol and g["leg"] == leg and g["qty"] is not None
                and (not stamp or g["time"] <= stamp) and not g.get("retiring")]
        if not lots:
            return
        for _, g in lots:
            g["retiring"] = True
        self.save()
        for cid, g in lots:
            self.cleanup(cid, g)

    def cleanup(self, cid, g, attempt=0):
        # Cancel limits first, even when the conditional order is already gone.
        executing = g.get("stopping") and not (g.get("finished") or g.get("retiring"))
        failed = False
        for kind in (("tp",) if executing else ("tp", "sl")):
            if kind not in g["children"]:
                continue
            try:
                self.cancel_children(g, g.get("finished"), only=kind)
            except Exception as exc:
                failed = True
                self.api.report("保护撤单", exc)
        if not failed:
            if executing:
                return
            if g.get("reserved") and not g.get("retiring"):
                g.pop("finished", None)
                g["qty"] = "0"
                self.save()
            else:
                self.discard(cid)
        elif attempt < 2 and hasattr(self, "queue"):
            retry = dict(e="_cleanup", parent=cid, attempt=attempt + 1)
            timer = threading.Timer((1, 4)[attempt], self.queue.put, args=(retry,))
            timer.daemon = True
            timer.start()

    def update(self, event):
        typ = event.get("e")
        o = event.get("o", {})
        cid = o.get("c") or o.get("caid")
        status = o.get("X")
        if typ == "_cleanup":
            group = self.groups.get(event["parent"])
            if group and (group.get("retiring") or group.get("finished") or group.get("stopping")):
                self.cleanup(event["parent"], group, event["attempt"])
            return
        if typ == "ACCOUNT_UPDATE":
            for p in event["a"].get("P", []):
                if D(p["pa"]) == 0:
                    self.retire_flat(p["s"], p["ps"], event.get("T"))
            return
        if typ not in ("ORDER_TRADE_UPDATE", "ALGO_UPDATE"):
            return
        if typ == "ORDER_TRADE_UPDATE" and cid in self.deferred:
            self.accepted_close(cid, status, o.get("z") or "0")
        if typ == "ORDER_TRADE_UPDATE" and status in (
            "FILLED",
            "CANCELED",
            "EXPIRED",
            "EXPIRED_IN_MATCH",
            "REJECTED",
        ):
            self.settle_close(cid, D(o.get("z") or 0))
        g = self.groups.get(cid)
        if g and g["qty"] is None:
            if status == "FILLED":
                g.update(qty=o["z"], price=o["ap"], parent=str(o["i"]), time=event["T"])
                self.save()
                self.arm(g)
            elif status in ("EXPIRED", "CANCELED", "REJECTED", "EXPIRED_IN_MATCH"):
                self.discard(cid)
            return
        for parent, g in list(self.groups.items()):
            for kind, c in list(g["children"].items()):
                if c["client"] != cid and str(o.get("i", "")) != c.get("actual"):
                    continue
                if g.get("retiring") or g.get("finished"):
                    if status in ("FILLED", "FINISHED", "CANCELED", "EXPIRED", "REJECTED"):
                        del g["children"][kind]
                        if g["children"]:
                            self.save()
                        else:
                            self.cleanup(parent, g)
                    return
                if typ == "ALGO_UPDATE" and o.get("ai") not in (None, "", 0, "0"):
                    c["actual"] = str(o["ai"])
                    self.save()
                changed = self.account_fill(
                    g, c, o.get("aq") if typ == "ALGO_UPDATE" else o.get("z")
                )
                if kind == "tp" and g.get("stopping") and status != "FILLED":
                    if status in ("CANCELED", "EXPIRED", "EXPIRED_IN_MATCH", "REJECTED"):
                        del g["children"][kind]
                        self.save()
                    return
                if status in ("EXPIRED", "EXPIRED_IN_MATCH", "REJECTED"):
                    if kind == "sl":
                        g.pop("stopping", None)
                    del g["children"][kind]
                    self.save()
                    self.api.report(
                        "自动保护",
                        ValueError(f'{g["symbol"]} {kind} {status}，请核对保护单'),
                    )
                    return
                if status in (
                    "FILLED",
                    "CANCELED",
                    "FINISHED",
                ):
                    g["finished"] = kind
                    self.save()
                    self.cleanup(parent, g)
                elif kind == "sl" and (changed or status in ("TRIGGERED", "PARTIALLY_FILLED")):
                    # One market stop can generate hundreds of partial fills.
                    # Cancel its peer once and never reprice it between trades.
                    if not g.get("stopping"):
                        g["stopping"] = True
                        self.save()
                        self.cleanup(parent, g)
                elif changed and not g.get("stopping"):
                    self.cancel_children(g, only="sl" if kind == "tp" else "tp")
                    self.arm(g)
                return

    def reconcile(self):
        for client, intent in list(self.deferred.items()):
            try:
                order = self.api.call(
                    "/fapi/v1/order",
                    dict(symbol=intent["symbol"], origClientOrderId=client),
                    signed=True,
                )
                self.accepted_close(client, order["status"], order["executedQty"])
            except Exception as exc:
                self.api.report("平仓委托核对", exc)

        reservations = {
            (g["symbol"], client)
            for g in self.groups.values()
            for client in g.get("reserved", {})
        }
        for symbol, client in reservations:
            try:
                r = self.api.call(
                    "/fapi/v1/order",
                    dict(symbol=symbol, origClientOrderId=client),
                    signed=True,
                )
                if r["status"] not in ("NEW", "PARTIALLY_FILLED"):
                    self.settle_close(client, D(r["executedQty"]))
            except Exception as exc:
                self.api.report("平仓预留核对", exc)
        changed_legs = set()
        failed_legs = set()
        for cid, g in list(self.groups.items()):
            try:
                if g.get("retiring") or g.get("finished"):
                    self.cleanup(cid, g)
                    continue
                if g["qty"] is None:
                    order = self.api.call(
                        "/fapi/v1/order",
                        dict(symbol=g["symbol"], origClientOrderId=cid),
                        signed=True,
                    )
                    if order["status"] == "FILLED":
                        g.update(
                            qty=order["executedQty"],
                            price=order["avgPrice"],
                            parent=str(order["orderId"]),
                            time=order["updateTime"],
                        )
                        self.save()
                    elif order["status"] not in ("NEW", "PARTIALLY_FILLED"):
                        self.discard(cid)
                    if g["qty"] is None:
                        continue
                for kind, c in list(g["children"].items()):
                    if kind == "tp":
                        order = self.api.call(
                            "/fapi/v1/order",
                            dict(symbol=g["symbol"], origClientOrderId=c["client"]),
                            signed=True,
                        )
                        c["id"] = str(order["orderId"])
                        status = order["status"]
                        self.account_fill(g, c, order.get("executedQty"))
                    else:
                        order = self.api.call(
                            "/fapi/v1/algoOrder",
                            dict(clientAlgoId=c["client"]),
                            signed=True,
                        )
                        c["id"] = str(order["algoId"])
                        status = order["algoStatus"]
                        if order.get("actualOrderId") not in (None, "", 0, "0"):
                            c["actual"] = str(order["actualOrderId"])
                            actual = self.api.call(
                                "/fapi/v1/order",
                                dict(symbol=g["symbol"], orderId=c["actual"]),
                                signed=True,
                            )
                            status = actual["status"]
                            self.account_fill(g, c, actual.get("executedQty"))
                            if status in ("NEW", "PARTIALLY_FILLED"):
                                g["stopping"] = True
                                self.save()
                    if kind == "tp" and g.get("stopping") and status == "CANCELED":
                        del g["children"][kind]
                        self.save()
                        continue
                    if status in ("EXPIRED", "EXPIRED_IN_MATCH", "REJECTED"):
                        if kind == "sl":
                            g.pop("stopping", None)
                        del g["children"][kind]
                        self.save()
                        continue
                    if status in (
                        "FILLED",
                        "FINISHED",
                        "CANCELED",
                        "EXPIRED",
                        "REJECTED",
                    ):
                        g["finished"] = kind
                        self.save()
                        self.cleanup(cid, g)
                        break
                if cid in self.groups:
                    self.save()
                    changed_legs.add((g["symbol"], g["leg"]))
            except Exception as exc:
                failed_legs.add((g["symbol"], g["leg"]))
                self.api.report("保护核对", exc)
        for symbol, leg in changed_legs - failed_legs:
            try:
                positions = self.api.call(
                    "/fapi/v3/positionRisk", dict(symbol=symbol), signed=True
                )
                held = sum(
                    abs(D(p["positionAmt"]))
                    for p in positions
                    if p["positionSide"] == leg
                )
                groups = [
                    g
                    for g in self.groups.values()
                    if g["symbol"] == symbol
                    and g["leg"] == leg
                    and g["qty"] is not None
                ]
                excess = sum(D(g["qty"]) for g in groups) - held
                if not held:
                    self.resize(symbol, leg)
                    continue
                if excess > 0:
                    self.resize(symbol, leg, excess)
                for g in self.groups.values():
                    if g.get("retiring") or g.get("finished"):
                        continue
                    if (
                        g["symbol"] == symbol
                        and g["leg"] == leg
                        and g["qty"] is not None
                    ):
                        if g.get("stopping"):
                            self.cancel_children(g, only="tp")
                            continue
                        for kind, c in list(g["children"].items()):
                            remaining = D(c.get("quantity", g["qty"])) - D(
                                c.get("filled", "0")
                            )
                            if remaining > D(g["qty"]):
                                self.cancel_children(g, only=kind)
                        self.arm(g)
            except Exception as exc:
                self.api.report("保护核对", exc)

    def run(self):
        while True:
            event = self.queue.get()
            if event is False:
                return
            try:
                with self.lock:
                    if event is None:
                        self.reconcile()
                    else:
                        self.update(event)
            except Exception as exc:
                self.api.report("自动保护", exc)
