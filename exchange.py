"""币安 U 本位合约 REST 客户端。只向固定官方主机签名，写请求不做网络重试。"""

import os
import sys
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
from urllib.request import HTTPSHandler, HTTPRedirectHandler, Request, build_opener



import error_log

BASE = "https://fapi.binance.com"


class ExchangeError(Exception):
    def __init__(self, status, code, message, retry_after=None):
        super().__init__(f"币安 HTTP {status} / {code}: {message}")
        self.status, self.code, self.retry_after = status, code, retry_after


def certificate_error(exc):
    while exc is not None:
        if isinstance(exc, ssl.SSLCertVerificationError):
            return exc
        exc = exc.reason if isinstance(exc, URLError) and isinstance(exc.reason, Exception) else exc.__cause__
    return None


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
    elif certificate_error(exc):
        label = "证书验证失败 · " + str(certificate_error(exc).verify_message)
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


class ReadBackoff:
    def __init__(self):
        self.lock = threading.Lock()
        self.until = 0
        self.counts = {}
        self.weight = None
        self.first_limit = None

    def observe(self, exc):
        info = diagnostic(exc)
        if info["status"] not in (418, 429) and info["code"] != -1003:
            return
        response = getattr(exc, "response", None)
        retry = response.headers.get("Retry-After") if response is not None else getattr(exc, "retry_after", None)
        now = time.time()
        try:
            delay = max(1, float(retry))
        except (TypeError, ValueError):
            try:
                delay = max(1, parsedate_to_datetime(retry).timestamp() - now)
            except (ValueError, TypeError, OverflowError):
                delay = 60
        deadline = max(now + (delay if retry or not info["until"] else 0), (info["until"] or 0)/1000)
        with self.lock:
            if deadline >= self.until:
                self.until = deadline
            if self.first_limit is None:
                self.first_limit = int(now)

    def count(self, source):
        with self.lock:
            self.counts[source] = self.counts.get(source, 0) + 1

    def usage(self, headers):
        value = headers.get("X-MBX-USED-WEIGHT-1M")
        if value is not None:
            with self.lock:
                self.weight = value

    def summary(self):
        with self.lock:
            return dict(counts=self.counts.copy(),weight=self.weight,firstLimit=self.first_limit)

    def check(self):
        with self.lock:
            if time.time() < self.until:
                raise ValueError("后台读取退避至 "+time.strftime("%H:%M:%S",time.localtime(self.until)))


READ_BACKOFF = ReadBackoff()


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class Binance:
    def __init__(self, pair=None):
        self.context = ssl.create_default_context()
        self.opener = build_opener(NoRedirect, HTTPSHandler(context=self.context))
        self.ca_lock = threading.Lock()
        self.extra_ca = False
        self.clock_lock = threading.Lock()
        self.clock_version = 0
        self.key, self.secret = pair or ("", "")
        self.offset = 0
        self.issues = {}
        self.issue_lock = threading.Lock()

    def connect_tls(self, connect):
        was_loaded = self.extra_ca
        try:
            return connect()
        except Exception as exc:
            cert = certificate_error(exc)
            if (was_loaded or sys.platform != "darwin" or os.environ.get("SSL_CERT_FILE")
                    or os.environ.get("SSL_CERT_DIR") or cert is None
                    or cert.verify_code not in (2, 18, 19, 20, 21)
                    or not os.access("/etc/ssl/cert.pem", os.R_OK)):
                raise
            with self.ca_lock:
                if not self.extra_ca:
                    self.context.load_verify_locations("/etc/ssl/cert.pem")
                    self.extra_ca = True
        return connect()

    def open_http(self, request):
        return self.connect_tls(lambda: self.opener.open(request, timeout=7))

    def websocket(self, url, **options):
        from websockets.sync.client import connect
        from websockets.proxy import get_proxy
        from websockets.uri import parse_uri
        proxy = get_proxy(parse_uri(url))
        if proxy and proxy.startswith("https://"):
            options["proxy_ssl"] = self.context
        READ_BACKOFF.check()
        try:
            return self.connect_tls(lambda: connect(url, ssl=self.context, proxy=proxy, **options))
        except Exception as exc:
            READ_BACKOFF.observe(exc)
            raise

    def signed_request(self, send):
        version = self.clock_version
        try:
            return send()
        except ExchangeError as exc:
            if exc.code != -1021:
                raise
        try:
            self.sync(version)
        except (ExchangeError, ConnectionError, OSError) as exc:
            raise ValueError("请求因时间戳被拒绝，校时失败，本次未重发") from exc
        return send()

    def report(self, source, exc=None):
        if exc is not None:
            error_log.record(source,exc)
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
        def send():
            return self._send_request(path, params, method=method, signed=signed)
        return self.signed_request(send) if signed else send()

    def _send_request(self, path, params, *, method, signed):
        if method == "GET":
            READ_BACKOFF.check()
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
            READ_BACKOFF.count(path)
            with self.open_http(req) as resp:
                READ_BACKOFF.usage(resp.headers)
                result = json.load(resp)
                self.report(path)
                return result
        except HTTPError as e:
            READ_BACKOFF.usage(e.headers)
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
            READ_BACKOFF.observe(error)
            self.report(path, error)
            raise error from None
        except (URLError, TimeoutError, ConnectionError) as e:
            self.report(path, e)
            raise ConnectionError(
                f"{method} {path} 连接异常（{type(e).__name__}）"
            ) from None

    def now(self):
        return int(time.time() * 1000) + self.offset

    def sync(self, version=None):
        with self.clock_lock:
            if version is not None and version != self.clock_version:
                return
            before = time.time_ns() // 1_000_000
            remote = self.call("/fapi/v1/time")["serverTime"]
            after = time.time_ns() // 1_000_000
            self.offset = remote - (before + after) // 2
            self.clock_version += 1
