"""币安 U 本位合约 REST 客户端。只向固定官方主机签名，写请求不做网络重试。"""

import hmac
import json
import time
import re
import socket
import ssl
import threading
from email.utils import parsedate_to_datetime
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener



BASE = "https://fapi.binance.com"


class ExchangeError(Exception):
    def __init__(self, status, code, message, retry_after=None):
        super().__init__(f"币安 HTTP {status} / {code}: {message}")
        self.status, self.code, self.retry_after = status, code, retry_after


def diagnostic(exc):
    response = getattr(exc, "response", None)
    status = getattr(exc, "status", None)
    code = getattr(exc, "code", None)
    message = str(exc) if isinstance(exc, ExchangeError) else ""
    retry = getattr(exc, "retry_after", None)
    if response is not None:
        status = response.status_code
        retry = response.headers.get("Retry-After")
        try:
            body = json.loads(response.body)
            message, code = body.get("msg", ""), body.get("code")
        except (ValueError, TypeError, AttributeError):
            pass
    reason = getattr(exc, "reason", exc)
    if status == 418 or "banned until" in message.lower():
        label = "IP 被封禁"
    elif status == 429 or code == -1003:
        label = "请求频率超限"
    elif code == -2015:
        label = "鉴权失败，请核对密钥、出口 IP 白名单及合约权限"
    elif code == -1022:
        label = "签名无效"
    elif code == -1021:
        label = "时间戳超出允许窗口"
    elif status in (401, 403, 451):
        label = {401:"身份验证失败", 403:"访问被拒绝", 451:"地区访问受限"}[status]
    elif isinstance(reason, socket.gaierror):
        label = "DNS 解析失败"
    elif isinstance(reason, ConnectionRefusedError):
        label = "连接被拒绝"
    elif isinstance(reason, ConnectionResetError):
        label = "连接被对端重置"
    elif isinstance(reason, TimeoutError):
        label = "连接或响应超时"
    elif isinstance(reason, ssl.SSLError):
        label = "TLS 握手或证书验证失败"
    else:
        label = message.split(": ", 1)[-1] or type(reason).__name__
    until = None
    if label == "IP 被封禁":
        match = re.search(r"banned until\s+(\d{10,13})\b", message, re.I)
        if match:
            until = int(match[1]) * (1000 if len(match[1]) == 10 else 1)
        elif retry is not None:
            try:
                until = int((time.time() + int(retry)) * 1000)
            except (ValueError, TypeError):
                try:
                    until = int(parsedate_to_datetime(retry).timestamp() * 1000)
                except (ValueError, TypeError, OverflowError):
                    pass
    return dict(reason=label, status=status, code=code, until=until)


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class Binance:
    def __init__(self, pair=None):
        self.opener = build_opener(NoRedirect)
        self.key, self.secret = pair or ("", "")
        self.offset = 0
        self.issues = {}
        self.issue_lock = threading.Lock()

    def report(self, source, exc=None):
        with self.issue_lock:
            if exc is None:
                self.issues.pop(source, None)
            else:
                self.issues[source] = diagnostic(exc)

    def diagnostics(self):
        with self.issue_lock:
            return self.issues.copy()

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
                result = json.load(resp)
                self.report(path)
                return result
        except HTTPError as e:
            try:
                err = json.loads(e.read())
            except ValueError:
                err = {}
            # Keep URLs, signed payloads and headers out of diagnostics.
            error = ExchangeError(
                e.code,
                err.get("code"),
                err.get("msg", "请求失败"),
                e.headers.get("Retry-After"),
            )
            self.report(path, error)
            raise error from None
        except (URLError, TimeoutError, ConnectionError) as e:
            self.report(path, e)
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
