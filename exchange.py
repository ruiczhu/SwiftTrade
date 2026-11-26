"""币安 U 本位合约 REST 客户端。只向固定官方主机签名，写请求不做网络重试。"""

import hmac
import json
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener



BASE = "https://fapi.binance.com"


class ExchangeError(Exception):
    def __init__(self, status, code, message, retry_after=None):
        super().__init__(f"币安 HTTP {status} / {code}: {message}")
        self.status, self.code, self.retry_after = status, code, retry_after


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class Binance:
    def __init__(self, pair=None):
        self.opener = build_opener(NoRedirect)
        self.key, self.secret = pair or ("", "")
        self.offset = 0

    def call(self, path, params=None, *, method="GET", signed=False):
        if method != "GET" and (method, path) != ("POST", "/fapi/v1/order/test"):
            raise ValueError("研究模式禁止真实委托及账户写入")
        return self._request(path, params, method=method, signed=signed)

    def _request(self, path, params, *, method, signed):
        params = dict(params or {})
        headers = {}
        if signed:
            if not self.key:
                raise ValueError("请先启用密钥配置")
            params.update(timestamp=self.now(), recvWindow=5000)
            headers["X-MBX-APIKEY"] = self.key
        query = urlencode(params)
        if signed:
            signature = hmac.digest(
                self.secret.encode(), query.encode(), "sha256"
            ).hex()
            query += "&signature=" + signature
        url = BASE + path
        data = None
        if method == "POST":
            data = query.encode()
        elif query:
            url += "?" + query
        req = Request(url, data=data, method=method, headers=headers)
        try:
            with self.opener.open(req, timeout=7) as resp:
                return json.load(resp)
        except HTTPError as e:
            try:
                err = json.loads(e.read())
            except ValueError:
                err = {}
            # Keep URLs, signed payloads and headers out of diagnostics.
            raise ExchangeError(
                e.code,
                err.get("code"),
                err.get("msg", "请求失败"),
                e.headers.get("Retry-After"),
            ) from None
        except (URLError, TimeoutError, ConnectionError) as e:
            raise ConnectionError(
                f"{method} {path} 连接异常（{type(e).__name__}）"
            ) from None

    def now(self):
        return int(time.time() * 1000) + self.offset

    def sync(self):
        before = time.time_ns() // 1_000_000
        remote = self.call("/fapi/v1/time")["serverTime"]
        after = time.time_ns() // 1_000_000
        self.offset = remote - (before + after) // 2
