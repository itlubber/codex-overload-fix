#!/usr/bin/env python3
"""Local retry relay for Codex /responses.

Listens on http://127.0.0.1:<port> and forwards to
https://chatgpt.com/backend-api/codex, retrying when the upstream answers
with a server-overload ("Selected model is at capacity") response instead of
handing that failure straight to Codex.

Everything is byte-transparent: request bodies (including zstd-compressed
ones) and auth headers are forwarded untouched. Only the very start of the
SSE stream is inspected to decide whether the attempt succeeded.
"""

import argparse
import gzip
import contextlib
import email.utils
import hashlib
import hmac
import http.client
import io
import json
import math
import os
import random
import select
import socket
import socketserver
import subprocess
import sys
import threading
import time
import zlib
from urllib.parse import urlsplit, parse_qs
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HOP_BY_HOP = {
    "connection",
    "proxy-connection",
    "keep-alive",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "host",
    "content-length",
    "accept-encoding",
}

OVERLOAD_CODES = {
    "server_overloaded",      # response.failed / response.error
    "server_is_overloaded",   # bare {"type":"error"} event (observed on real traffic)
    "service_unavailable_error",
    "flex_unavailable",
    "queue_full",
}


# Classifier and framing adapted from lighthouser-agent and ballardmandy69;
# non-streaming handling and output coverage inspired by yyx0506 (MIT).
def is_denied(err):
    if not isinstance(err, dict):
        return False
    text = " ".join(str(err.get(k) or "").lower() for k in ("code", "type", "message"))
    return any(word in text for word in ("quota", "billing", "insufficient", "authentication", "unauthorized", "invalid_api_key"))


def is_overload(err):
    if not isinstance(err, dict) or is_denied(err):
        return False
    code, etype, msg = (str(err.get(k) or "").lower() for k in ("code", "type", "message"))
    return code in OVERLOAD_CODES or etype in OVERLOAD_CODES or "at capacity" in msg or "overloaded" in msg


class SSEFrames:
    """Frame multiline SSE data across chunks, including CR, LF and CRLF."""
    def __init__(self, max_bytes=None):
        self.max_bytes = max_bytes
        self.event_bytes = 0
        self.line_length = 0
        self.skipping = False
        self.skipped = 0
        self.line = bytearray()
        self.data = []
        self.after_cr = False

    def feed(self, chunk):
        for char in chunk:
            if self.after_cr:
                self.after_cr = False
                if char == 10:
                    continue
            if char in (10, 13):
                line = bytes(self.line)
                self.line.clear()
                self.after_cr = char == 13
                empty = self.line_length == 0
                self.line_length = 0
                if empty:
                    self.event_bytes = 0
                    self.skipping = False
                    if self.data:
                        payload = b"\n".join(self.data)
                        self.data.clear()
                        yield payload
                elif not self.skipping and line.startswith(b"data:"):
                    value = line[5:]
                    self.data.append(value[1:] if value.startswith(b" ") else value)
            else:
                self.line_length += 1
                self.event_bytes += 1
                if self.max_bytes is not None and self.event_bytes > self.max_bytes:
                    if not self.skipping:
                        self.skipped += 1
                    self.skipping = True
                    self.line.clear()
                    self.data.clear()
                if not self.skipping:
                    self.line.append(char)


class ResponseHeaders(dict):
    # Scheduling metadata is not an HTTP header and must never be forwarded.
    event_retry_after = 0.0


class ResponseHeaders(dict):
    # Scheduling metadata is not an HTTP header and must never be forwarded.
    event_retry_after = 0.0


def retry_after(headers):
    normalized = {str(k).lower(): v for k, v in headers.items()}
    delays = [getattr(headers, "event_retry_after", 0.0)]
    for key, divisor in (("retry-after", 1), ("retry-after-ms", 1000)):
        value = normalized.get(key, "")
        try:
            delay = float(value) / divisor
        except (ValueError, TypeError, OverflowError):
            try:
                delay = email.utils.parsedate_to_datetime(value).timestamp() - time.time() if divisor == 1 and isinstance(value, str) else 0
            except (ValueError, TypeError, OverflowError):
                delay = 0
        if math.isfinite(delay):
            delays.append(max(0.0, min(delay, 86400.0)))
    return max(delays)


def event_details(payload):
    try:
        evt = json.loads(payload)
    except (ValueError, TypeError, RecursionError):
        return None, {}
    if not isinstance(evt, dict):
        return None, {}
    response = evt.get("response")
    response = response if isinstance(response, dict) else {}
    error = response.get("error") or evt.get("error")
    return evt.get("type"), error if isinstance(error, dict) else evt


def event_delay(error):
    headers = error.get("headers")
    return retry_after(headers) if isinstance(headers, dict) else 0.0


class InterruptibleReader(io.RawIOBase):
    """Poll socket reads below BufferedReader, where timeouts remain resumable."""
    def __init__(self, sock, watch, idle_timeout):
        self.sock, self.watch, self.idle_timeout = sock, watch, idle_timeout
        self.reference = sock.makefile('rb', buffering=0)

    def readable(self):
        return True

    def readinto(self, buffer):
        deadline = time.monotonic() + (self.watch.stream_idle_timeout or self.idle_timeout)
        while True:
            if self.watch.reason:
                raise OSError(self.watch.reason)
            now = time.monotonic()
            if self.watch.release_buffer is not None and now >= self.watch.deadline:
                # Stay inside the same HTTPResponse.read1(). Unwinding here
                # can discard a partially consumed chunk delimiter or size.
                self.watch.release_buffer()
            if now >= deadline:
                raise TimeoutError('upstream idle timeout')
            try:
                return self.sock.recv_into(buffer)
            except socket.timeout:
                continue

    def close(self):
        self.reference.close()
        super().close()


class WatchedSocket:
    def __init__(self, sock, watch, timeout):
        self.sock, self.watch, self.timeout = sock, watch, timeout
        sock.settimeout(min(0.2, timeout))

    def makefile(self, mode, buffering=None):
        return io.BufferedReader(InterruptibleReader(self.sock, self.watch, self.timeout))

    def __getattr__(self, name):
        return getattr(self.sock, name)


class ConnectionWatch:
    """Cancel blocked I/O without replaying an ambiguously accepted POST."""
    def __init__(self, conn, cancelled, deadline):
        self.conn, self.cancelled, self.deadline = conn, cancelled, deadline
        self.sock = None
        self.committed = False
        self.release_buffer = None
        self.stream_idle_timeout = None
        self.reason = None
        self.lock = threading.Lock()
        self.done = threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def run(self):
        while not self.done.wait(0.05):
            with self.lock:
                if self.cancelled():
                    self.reason = "client closed"
                elif not self.committed and self.release_buffer is None and time.monotonic() >= self.deadline:
                    self.reason = "deadline"
                if not self.reason:
                    continue
                sock = self.sock or self.conn.sock
                if sock:
                    with contextlib.suppress(OSError):
                        sock.shutdown(socket.SHUT_RDWR)
                    return

    def commit(self):
        with self.lock:
            if self.reason:
                raise OSError(self.reason)
            self.committed = True
            self.release_buffer = None

    def close(self):
        self.done.set()
        self.thread.join(timeout=0.2)
        self.release_buffer = None


LOG_LOCK = threading.Lock()
LOG_SIZE = [0]
LOG_MAX = 8 * 1024 * 1024


def log(msg):
    line = f"{time.strftime('%Y-%m-%d %H:%M:%S')} {msg}"
    with LOG_LOCK:
        print(line, flush=True)
        if ARGS.log:
            try:
                if LOG_SIZE[0] > LOG_MAX:
                    os.replace(ARGS.log, ARGS.log + ".1")
                    LOG_SIZE[0] = 0
                with open(ARGS.log, "a", encoding="utf-8") as f:
                    f.write(line + "\n")
                LOG_SIZE[0] += len(line) + 1
            except OSError:
                pass


ARGS = None
_SYS_PROXY_CACHE = [0.0, None]


def parse_proxy_addr(value):
    if not value or not isinstance(value, str):
        return None
    raw = value.strip()
    low = raw.lower()
    if low in ("", "auto", "none", "direct", "off"):
        return None
    if "://" in raw:
        scheme, _, rest = raw.partition("://")
        if scheme.lower() not in ("http", "https"):
            return None
        raw = rest
    raw = raw.split("/", 1)[0].strip()
    if "@" in raw:
        raw = raw.rsplit("@", 1)[1]
    host, _, port_s = raw.partition(":")
    if not host:
        return None
    try:
        return (host, int(port_s or 80))
    except ValueError:
        return None


def _detect_linux_desktop_proxy():
    # systemd --user units do not inherit ~/.bashrc exports; check /etc/environment
    # and GNOME gsettings manual HTTP(S) proxy when env/getproxies() is empty.
    try:
        if os.path.isfile("/etc/environment"):
            with open("/etc/environment", "r", encoding="utf-8", errors="ignore") as fh:
                env_map = {}
                for raw_line in fh:
                    line = raw_line.strip()
                    if not line or line.startswith("#") or "=" not in line:
                        continue
                    if line.startswith("export "):
                        line = line[7:].strip()
                    k, _, v = line.partition("=")
                    env_map[k.strip()] = v.strip().strip('"').strip("'")
                cand = (env_map.get("HTTPS_PROXY") or env_map.get("https_proxy")
                        or env_map.get("HTTP_PROXY") or env_map.get("http_proxy") or "")
                parsed = parse_proxy_addr(cand)
                if parsed:
                    return parsed
    except OSError:
        pass
    try:
        mode = subprocess.run(
            ["gsettings", "get", "org.gnome.system.proxy", "mode"],
            capture_output=True, text=True, timeout=0.5, check=False,
        ).stdout.strip().strip("'")
        if mode == "manual":
            for proto in ("https", "http"):
                host = subprocess.run(
                    ["gsettings", "get", f"org.gnome.system.proxy.{proto}", "host"],
                    capture_output=True, text=True, timeout=0.5, check=False,
                ).stdout.strip().strip("'")
                port = subprocess.run(
                    ["gsettings", "get", f"org.gnome.system.proxy.{proto}", "port"],
                    capture_output=True, text=True, timeout=0.5, check=False,
                ).stdout.strip()
                if host and port.isdigit() and int(port) > 0:
                    return (host, int(port))
    except (OSError, subprocess.SubprocessError):
        pass
    return None


def detect_system_proxy():
    now = time.monotonic()
    if now - _SYS_PROXY_CACHE[0] < 3.0:
        return _SYS_PROXY_CACHE[1]
    detected = None
    try:
        proxies = urllib.request.getproxies()
        candidate = proxies.get("https") or proxies.get("http") or ""
        detected = parse_proxy_addr(candidate)
        if not detected and sys.platform.startswith("linux"):
            detected = _detect_linux_desktop_proxy()
    except Exception:
        detected = None
    _SYS_PROXY_CACHE[0] = now
    _SYS_PROXY_CACHE[1] = detected
    return detected


def resolve_proxy():
    if ARGS.upstream_host in ("127.0.0.1", "localhost", "::1"):
        return None
    cfg = getattr(ARGS, "proxy", None)
    if cfg == "none":
        return None
    if isinstance(cfg, tuple):
        try:
            with socket.create_connection(cfg, timeout=0.15):
                return cfg
        except OSError:
            fallback = detect_system_proxy()
            return fallback if fallback else cfg
    return detect_system_proxy()


def upstream_connection(timeout):
    host = ARGS.upstream_host
    port = ARGS.upstream_port
    proxy = resolve_proxy()
    if proxy:
        phost, pport = proxy
        conn = http.client.HTTPSConnection(phost, pport, timeout=timeout)
        conn.set_tunnel(host, port)
        conn._relay_route = (proxy, host, port)
        return conn
    if ARGS.upstream_scheme == "http":
        return http.client.HTTPConnection(host, port, timeout=timeout)
    return http.client.HTTPSConnection(host, port, timeout=timeout)


class IdleTunnels:
    """Exclusively lend recently drained TLS sockets, never HTTP parser state."""
    def __init__(self, limit=8, ttl=20):
        self.limit, self.ttl = limit, ttl
        self.idle = []
        self.lock = threading.Lock()

    def expire(self):
        with self.lock:
            now = time.monotonic()
            while self.idle and self.idle[0][0] <= now:
                self.idle.pop(0)[2].close()

    def close(self):
        with self.lock:
            while self.idle:
                self.idle.pop()[2].close()

    def put(self, key, sock):
        with self.lock:
            self.idle.append((time.monotonic() + self.ttl, key, sock))
            if len(self.idle) > self.limit:
                self.idle.pop(0)[2].close()

    def take(self, key, timeout):
        with self.lock:
            for i in reversed(range(len(self.idle))):
                expires, route, sock = self.idle[i]
                if route != key:
                    continue
                self.idle.pop(i)
                try:
                    # Readability could mean EOF, a TLS alert or leftover data.
                    if expires > time.monotonic() and not sock.pending() and not any(
                            select.select([sock], [], [sock], 0)):
                        sock.settimeout(timeout)  # undo WatchedSocket's read polling
                        return sock
                except (OSError, ValueError):
                    pass
                sock.close()
        return None


TUNNELS = IdleTunnels()


def connect_upstream(conn, headers):
    route = getattr(conn, "_relay_route", None)
    if route is not None:
        # Keep sessions isolated without retaining credentials in the pool.
        identity = sorted((k.lower(), v) for k, v in headers.items() if k.lower() in (
            "authorization", "chatgpt-account-id", "cookie", "openai-organization", "openai-project", "x-api-key"))
        key = (route, hashlib.sha256(json.dumps(identity).encode()).digest())
        conn._relay_pool_key = key
        conn.sock = TUNNELS.take(key, conn.timeout)
        if conn.sock is not None:
            log("upstream: reused TLS tunnel")
            return
    conn.connect()


def finish_upstream(conn, resp, complete, watch=None):
    if watch:
        watch.close()
        complete = complete and not watch.reason and not watch.thread.is_alive()
    key = getattr(conn, "_relay_pool_key", None)
    reusable = (complete and key is not None and conn.sock is not None and
                resp.status == 200 and not resp.will_close and
                (resp.length == 0 or (resp.chunked and resp.isclosed())))
    if hasattr(resp, "close"):
        resp.close()
    if reusable:
        sock, conn.sock = conn.sock, None
        TUNNELS.put(key, sock.sock if isinstance(sock, WatchedSocket) else sock)
    conn.close()


def read_request_body(handler):
    te = (handler.headers.get("Transfer-Encoding") or "").lower()
    if "chunked" in te:
        chunks = []
        while True:
            line = handler.rfile.readline(65536)
            if not line:
                break
            size = int(line.split(b";")[0].strip() or b"0", 16)
            if size == 0:
                handler.rfile.readline(65536)
                break
            chunks.append(handler.rfile.read(size))
            handler.rfile.readline(65536)
        return b"".join(chunks)
    length = int(handler.headers.get("Content-Length") or 0)
    return handler.rfile.read(length) if length else b""


def forward_headers(handler):
    out = {}
    for k, v in handler.headers.items():
        if k.lower() in HOP_BY_HOP:
            continue
        out[k] = v
    out["Host"] = ARGS.upstream_host
    out["Accept-Encoding"] = "identity"
    return out


def classify_event(payload):
    """Only known empty setup events may be buffered; unknown output commits."""
    try:
        evt = json.loads(payload)
    except (ValueError, TypeError):
        return "commit", "unknown event"
    if not isinstance(evt, dict):
        return "commit", "unknown event"
    kind = evt.get("type")
    response = evt.get("response")
    response = response if isinstance(response, dict) else {}
    err = response.get("error") or evt.get("error")
    if kind in ("error", "response.error", "response.failed"):
        err = err if isinstance(err, dict) else evt
        return ("retry", "overload") if is_overload(err) else ("commit", "error event")
    if kind in ("response.created", "response.in_progress", "response.queued", "response.metadata", "ping"):
        return ("commit", "lifecycle output") if response.get("output") else (None, None)
    item = evt.get("item")
    if (kind == "response.output_item.added" and isinstance(item, dict)
            and item.get("type") == "message" and item.get("role") == "assistant"
            and item.get("content") == []
            and set(item) <= {"id", "type", "role", "status", "content", "phase",
                              "metadata", "internal_chat_message_metadata_passthrough"}):
        return None, None
    return "commit", "output event"


def attempt(path, headers, body, timeout, commit_by, cancelled=lambda: False,
            stream_idle_timeout=None, buffer_response=False, on_buffer_timeout=None):
    """Preserve response bytes; retry explicit refusals or pre-send connect errors."""
    conn = upstream_connection(min(timeout, max(0.05, commit_by - time.monotonic())))
    watch = ConnectionWatch(conn, cancelled, commit_by)
    retained = False
    complete = False
    resp = None
    buffered = bytearray()
    parser = None
    try:
        try:
            connect_upstream(conn, headers)
        except (OSError, http.client.HTTPException) as exc:
            return "retry", 0, {}, b"", None, "connect error: " + type(exc).__name__
        watch.sock = conn.sock
        conn.request("POST", path, body=body, headers=headers)
        conn.sock = WatchedSocket(conn.sock, watch, timeout)
        resp = conn.getresponse()
        response_headers = ResponseHeaders(resp.getheaders())
        if resp.status != 200:
            data = resp.read()
            try:
                doc = json.loads(data)
                error = doc.get("error", doc) if isinstance(doc, dict) else {}
            except ValueError:
                error = {}
            mode = "retry" if resp.status in (429, 500, 502, 503, 504) and not is_denied(error) else "passthrough"
            return mode, resp.status, response_headers, data, None, "http " + str(resp.status)
        ctype = resp.getheader("Content-Type", "").lower()
        encoding = resp.getheader("Content-Encoding", "identity").lower()
        if (ctype and "text/event-stream" not in ctype) or encoding not in ("", "identity"):
            # No SSE inspection of JSON, binary, or compressed bodies.
            watch.commit()
            conn._relay_watch = watch
            retained = True
            return "stream", 200, response_headers, b"", conn, resp
        watch.stream_idle_timeout = stream_idle_timeout
        if buffer_response:
            # The reader can flush while waiting for a chunk header, without
            # interrupting the HTTP decoder or writing from a second thread.
            def release_buffer():
                watch.commit()
                on_buffer_timeout(response_headers, buffered)

            if on_buffer_timeout is not None:
                watch.release_buffer = release_buffer
            buffer_limit = getattr(ARGS, "buffer_limit", 64 * 1024 * 1024)
            parser = SSEFrames(max_bytes=buffer_limit)
            while True:
                if len(buffered) >= buffer_limit:
                    watch.commit()
                    conn._relay_buffer_cap_hit = True
                    conn._relay_watch = watch
                    retained = True
                    return "stream", 200, response_headers, bytes(buffered), conn, resp
                chunk = resp.read1(min(65536, buffer_limit - len(buffered)))
                if watch.committed:
                    # The prefix was sent during read1. Never classify or
                    # replay bytes arriving after this point.
                    conn._relay_watch = watch
                    retained = True
                    return "stream", 200, response_headers, chunk, conn, resp
                if not chunk:
                    if not buffered:
                        return "passthrough", 502, {"Content-Type": "text/plain"}, b"relay: upstream ended before output\n", None, "early EOF"
                    for payload in parser.feed(b"\n\n"):
                        if not payload:
                            continue
                        verdict, info = classify_event(payload)
                        if verdict == "retry":
                            _, error = event_details(payload)
                            response_headers.event_retry_after = event_delay(error)
                            return "retry", 200, response_headers, bytes(buffered), None, info
                    complete = True
                    return "buffered", 200, response_headers, bytes(buffered), None, None
                buffered.extend(chunk)
                if not ctype:
                    stripped = buffered.lstrip()
                    if stripped and not stripped.startswith((b"event:", b"data:", b":")):
                        watch.commit()
                        conn._relay_watch = watch
                        retained = True
                        return "stream", 200, response_headers, bytes(buffered), conn, resp
                for payload in parser.feed(chunk):
                    if not payload:
                        continue
                    verdict, info = classify_event(payload)
                    if verdict == "retry":
                        _, error = event_details(payload)
                        response_headers.event_retry_after = event_delay(error)
                        return "retry", 200, response_headers, bytes(buffered), None, info
        prelude = bytearray()
        prelude_limit = getattr(ARGS, "prelude_limit", 4194304)
        parser = SSEFrames(max_bytes=prelude_limit)
        while True:
            chunk = resp.read1(min(65536, prelude_limit - len(prelude)))
            if not chunk:
                # EOF is not evidence of overload. Surface it without replay.
                return "passthrough", 502, {"Content-Type": "text/plain"}, b"relay: upstream ended before output\n", None, "early EOF"
            prelude.extend(chunk)
            if not ctype:
                stripped = prelude.lstrip()
                if stripped and not stripped.startswith((b"event:", b"data:", b":")):
                    watch.commit()
                    conn._relay_watch = watch
                    retained = True
                    return "stream", 200, response_headers, bytes(prelude), conn, resp
            for payload in parser.feed(chunk):
                if not payload:
                    continue
                verdict, info = classify_event(payload)
                if verdict == "retry":
                    _, error = event_details(payload)
                    response_headers.event_retry_after = event_delay(error)
                    return "retry", 200, response_headers, bytes(prelude), None, info
                if verdict == "commit":
                    break
            else:
                verdict = None
            if verdict == "commit" or len(prelude) >= prelude_limit:
                conn._relay_prelude_cap_hit = verdict != "commit"
                watch.commit()
                conn._relay_watch = watch
                retained = True
                return "stream", 200, response_headers, bytes(prelude), conn, resp
    except (OSError, ValueError, http.client.HTTPException) as exc:
        reason = watch.reason or ("upstream idle timeout" if isinstance(exc, TimeoutError) else "transport interrupted")
        if watch.committed:
            # A failed write or the first read after release cannot start a
            # second HTTP response, even if the prefix looks retryable.
            return "closed", 200, {}, b"", None, reason
        if parser is not None and not watch.reason:
            for payload in parser.feed(b"\n\n"):
                if not payload:
                    continue
                verdict, info = classify_event(payload)
                if verdict == "retry":
                    _, error = event_details(payload)
                    response_headers.event_retry_after = event_delay(error)
                    return "retry", 200, response_headers, bytes(buffered), None, info
        status = 504 if reason in ("deadline", "upstream idle timeout") or time.monotonic() >= commit_by else 502
        return "passthrough", status, {"Content-Type": "text/plain"}, b"relay: upstream interrupted; request not replayed\n", None, reason
    finally:
        if not retained:
            finish_upstream(conn, resp, complete, watch)


def analyze(handler, body):
    """One-line size breakdown of a /responses body. Sizes only, no content."""
    if len(body) > 64 << 20:
        return f" | analyze-skipped({len(body)}B too large)"
    enc = (handler.headers.get("Content-Encoding") or "").lower()
    try:
        if enc in ("", "identity"):
            raw = body
        elif enc == "gzip":
            raw = gzip.decompress(body)
        elif enc == "deflate":
            raw = zlib.decompress(body)
        elif enc == "zstd":
            try:
                from compression import zstd
                raw = zstd.decompress(body)
            except Exception:
                import zstandard
                raw = zstandard.ZstdDecompressor().decompress(body, max_output_size=64 << 20)
        else:
            return f" enc={enc} analysis-skipped"
        doc = json.loads(raw)
    except Exception as exc:  # noqa: BLE001
        return f" analyze-failed({exc.__class__.__name__})"

    parts = []
    if doc.get("model"):
        parts.append(f"model={doc['model']}")
    _r = doc.get("reasoning") or {}
    if isinstance(_r, dict) and _r.get("effort"):
        parts.append(f"effort={_r['effort']}")
    if doc.get("service_tier"):
        parts.append(f"tier={doc['service_tier']}")
    if isinstance(doc.get("instructions"), str):
        parts.append(f"instructions={len(doc['instructions'])}c")
    tools = doc.get("tools") or []
    if tools:
        tb = len(json.dumps(tools, ensure_ascii=False).encode())
        parts.append(f"tools={tb}B/{len(tools)}")
    items = doc.get("input") or []
    if isinstance(items, list):
        by = {}
        for it in items:
            role = it.get("type") or "?"
            if role == "message":
                role = "msg:" + (it.get("role") or "?")
            b = len(json.dumps(it, ensure_ascii=False).encode())
            by[role] = by.get(role, 0) + b
        top = ",".join(f"{k}={v}" for k, v in sorted(by.items(), key=lambda kv: -kv[1])[:4])
        parts.append(f"input={len(json.dumps(items, ensure_ascii=False).encode())}B/{len(items)}it({top})")
    if doc.get("prompt_cache_key"):
        parts.append("cache_key=yes")
    return " | " + (" ".join(parts) if parts else "empty")


class LocalRelayServer(ThreadingHTTPServer):
    def service_actions(self):
        TUNNELS.expire()

    def server_bind(self):
        # HTTPServer.server_bind performs reverse DNS before listen(). That can
        # block indefinitely on macOS even though this server is loopback-only.
        socketserver.TCPServer.server_bind(self)
        self.server_name, self.server_port = self.socket.getsockname()[:2]


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):  # silence default stderr logging
        pass

    def _proxy(self):
        # A nonce signed by the installer's local key proves a listener knows
        # that key without sending the key or any Codex credentials to it.
        parsed = urlsplit(self.path)
        if (self.command == "GET" and parsed.path.rstrip("/").endswith("/responses")
                and self.headers.get("Upgrade", "").lower() == "websocket"):
            # Built-in openai tries WebSocket first. Explicitly decline the
            # upgrade so Codex falls back to HTTP/SSE; never proxy credentials
            # or attempt to buffer a persistent WebSocket as an HTTP response.
            self._send_simple(426, {"Content-Type": "text/plain"},
                              b"relay: WebSocket unavailable; use HTTP/SSE\n")
            return
        if self.command == "POST" and parsed.path == "/__codex_overload_reload":
            q = parse_qs(parsed.query)
            nonce = q.get("nonce", [""])[0]
            sig = q.get("sig", [""])[0]
            if ARGS.identity_key and len(nonce) == 64:
                expected = hmac.new(ARGS.identity_key, (nonce + ":reload").encode("ascii"), hashlib.sha256).hexdigest()
                if hmac.compare_digest(sig, expected):
                    self._send_simple(200, {"Content-Type": "text/plain"}, b"reloading\n")
                    threading.Timer(0.1, lambda: os._exit(0)).start()
                    return
            self._send_simple(403, {"Content-Type": "text/plain"}, b"forbidden\n")
            return
        if self.command == "GET" and parsed.path == "/__codex_overload_health":
            nonce = parse_qs(parsed.query).get("nonce", [""])[0]
            if ARGS.identity_key and len(nonce) == 64 and all(c in "0123456789abcdef" for c in nonce):
                proof = nonce + ":" + ARGS.relay_digest
                signature = hmac.new(ARGS.identity_key, proof.encode("ascii"), hashlib.sha256).hexdigest()
                self._send_simple(200, {"Content-Type": "text/plain"}, (ARGS.relay_digest + ":" + signature).encode("ascii"))
            else:
                self._send_simple(404, {"Content-Type": "text/plain"}, b"not found\n")
            return
        path = self.path
        upstream_path = ARGS.upstream_prefix + path
        body = read_request_body(self)
        headers = forward_headers(self)

        is_responses = self.command == "POST" and path.split("?")[0].endswith("/responses")
        if not is_responses:
            self._passthrough(upstream_path, headers, body)
            return

        cport = self.client_address[1]
        log(f"[{cport}] {self.command} {path} ({len(body)}B){analyze(self, body)}")
        deadline = time.monotonic() + ARGS.total_budget
        attempt_no = 0
        last = None
        flushed = None

        def flush_on_timeout(resp_headers, prefix):
            nonlocal flushed
            log(f"[{cport}] buffer_timeout={commit_window:g}s; committing without replay")
            log(f"[{cport}] attempt {attempt_no}: ok, streaming")
            self._start_stream(resp_headers, prefix)
            flushed = prefix

        while True:
            if self._client_gone():
                # Codex cancelled the turn or exited; stop burning upstream quota.
                log(f"[{cport}] abandoning retries after {attempt_no} attempts (client gone)")
                return
            if time.monotonic() >= deadline:
                log(f"[{cport}] giving up after {attempt_no} attempts")
                if last:
                    self._retry_failure(*last)
                else:
                    self._send_simple(504, {"Content-Type": "text/plain"}, b"relay: retry deadline reached\n")
                return
            attempt_no += 1
            buffering = bool(getattr(ARGS, "buffer_response", False))
            commit_window = (getattr(ARGS, "buffer_timeout", ARGS.commit_deadline)
                             if buffering else ARGS.commit_deadline)
            mode, status, resp_headers, prelude, conn, resp = attempt(
                upstream_path, headers, body, ARGS.timeout,
                min(deadline, time.monotonic() + commit_window), self._client_gone,
                stream_idle_timeout=getattr(ARGS, "stream_idle_timeout", None),
                buffer_response=buffering,
                on_buffer_timeout=flush_on_timeout,
            )
            if mode == "closed":
                log(f"[{cport}] stream ended: {resp}; terminal=none; not replayed")
                return
            if mode == "stream":
                if getattr(conn, "_relay_prelude_cap_hit", False):
                    log(f"[{cport}] prelude_cap_hit limit={len(prelude)}B; committing without replay")
                if getattr(conn, "_relay_prelude_cap_hit", False):
                    log(f"[{cport}] prelude_cap_hit limit={len(prelude)}B; committing without replay")
                if getattr(conn, "_relay_buffer_cap_hit", False):
                    log(f"[{cport}] buffer_cap_hit limit={len(prelude)}B; committing without replay")
                if flushed is None:
                    log(f"[{cport}] attempt {attempt_no}: ok, streaming")
                self._stream_back(resp_headers, prelude, conn, resp, flushed)
                return
            if mode == "buffered":
                log(f"[{cport}] attempt {attempt_no}: ok, buffered ({len(prelude)}B)")
                self._deliver_buffered(status, resp_headers, prelude)
                return
            if mode == "passthrough":
                log(f"[{cport}] attempt {attempt_no}: upstream {status}, passthrough ({resp})")
                self._send_simple(status, resp_headers, prelude)
                return
            last = (status, resp_headers, prelude)
            raw_ra = retry_after(resp_headers)
            eff_ra = (0.0 if raw_ra > ARGS.backoff_max else raw_ra) if status == 200 else raw_ra
            log(f"[{cport}] attempt {attempt_no}: retryable ({resp}) retry_after={eff_ra:g}s" + (f" (ignored_hint={raw_ra:g}s)" if raw_ra != eff_ra else ""))
            if attempt_no >= ARGS.max_attempts or time.monotonic() >= deadline:
                log(f"[{cport}] giving up after {attempt_no} attempts")
                self._retry_failure(*last)
                return
            delay = min(ARGS.backoff_max, ARGS.backoff_base * (1.6 ** (attempt_no - 1)))
            delay = max(delay * random.uniform(0.7, 1.3), eff_ra)
            end = min(deadline, time.monotonic() + delay)
            while time.monotonic() < end:
                if self._client_gone():
                    log(f"[{cport}] abandoning retries after {attempt_no} attempts (client gone)")
                    return
                time.sleep(min(0.1, max(0, end - time.monotonic())))

    def _retry_failure(self, status, headers, body):
        if status:
            self._send_simple(status, headers, body)
        else:
            self._send_simple(503, {"Content-Type": "text/plain"}, b"relay: upstream unavailable\n")

    def _client_gone(self):
        """True when the Codex side has closed its end of the socket."""
        try:
            readable, _, _ = select.select([self.connection], [], [], 0)
            if not readable:
                return False
            return self.connection.recv(1, socket.MSG_PEEK) == b""
        except (OSError, ValueError):
            return True

    def _passthrough(self, path, headers, body):
        started = time.time()
        conn = upstream_connection(ARGS.timeout)
        resp = None
        complete = False
        try:
            if self.command == "GET" and urlsplit(path).path.endswith("/models"):
                connect_upstream(conn, headers)
            conn.request(self.command, path, body=body or None, headers=headers)
            resp = conn.getresponse()
            data = resp.read()
            complete = True
        except Exception as exc:  # noqa: BLE001
            log(f"[{self.client_address[1]}] {self.command} {path} -> error {exc!r}")
            self._send_simple(502, {"Content-Type": "text/plain"}, f"relay: {exc}\n".encode())
            return
        finally:
            finish_upstream(conn, resp, complete)
        if not self._send_simple(resp.status, dict(resp.getheaders()), data):
            log(f"[{self.client_address[1]}] {self.command} {path} -> client closed")
            return
        log(f"[{self.client_address[1]}] {self.command} {path} -> {resp.status} "
            f"{len(data)}B in {time.time() - started:.1f}s")

    def _start_stream(self, resp_headers, prelude):
        self.send_response(200)
        ctype = next((v for k, v in resp_headers.items() if k.lower() == "content-type"), "text/event-stream")
        self.send_header("Content-Type", ctype)
        for key, value in resp_headers.items():
            if key.lower() not in HOP_BY_HOP | {"content-type", "cache-control"}:
                self.send_header(key, value)
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "close")
        self.end_headers()
        self.close_connection = True
        self.wfile.write(prelude)
        self.wfile.flush()

    def _stream_back(self, resp_headers, prelude, conn, resp, flushed=None):
        # Once committed, preserve all bytes and close even if header delivery fails.
        started = time.monotonic()
        forwarded = 0
        outcome = "eof"
        terminal = "none"
        parser = SSEFrames(max_bytes=262144)
        error_code = "none"
        retry_delay = 0.0
        has_ctype = any(k.lower() == "content-type" for k, _ in resp_headers.items())
        inspect_sse = ((not has_ctype or any(k.lower() == "content-type" and "text/event-stream" in v.lower()
                                             for k, v in resp_headers.items()))
                       and not any(k.lower() == "content-encoding" and v.lower() not in ("", "identity")
                                   for k, v in resp_headers.items()))

        def observe(chunk):
            nonlocal terminal, error_code, retry_delay
            if inspect_sse:
                for payload in parser.feed(chunk):
                    kind, error = event_details(payload)
                    if kind in ("response.completed", "response.failed", "response.incomplete",
                                "response.error", "error"):
                        terminal = kind
                        code = error.get("code")
                        error_code = ("none" if kind == "response.completed" else
                                      code if isinstance(code, str) and code in OVERLOAD_CODES else "other")
                        retry_delay = event_delay(error)
        try:
            if flushed is None:
                self._start_stream(resp_headers, prelude)
            else:
                forwarded += len(flushed)
                observe(flushed)
                self.wfile.write(prelude)
                self.wfile.flush()
            forwarded += len(prelude)
            observe(prelude)
            while True:
                chunk = resp.read1(65536) if hasattr(resp, "read1") else resp.read(65536)
                if not chunk:
                    break
                self.wfile.write(chunk)
                self.wfile.flush()
                forwarded += len(chunk)
                observe(chunk)
        except (OSError, http.client.HTTPException) as exc:
            outcome = "upstream idle timeout" if isinstance(exc, TimeoutError) else "transport interrupted"
        finally:
            watch = getattr(conn, "_relay_watch", None)
            if watch and watch.reason:
                outcome = watch.reason
            cport = getattr(self, "client_address", (None, "?"))[1]
            log(f"[{cport}] stream ended: {outcome}; terminal={terminal}; "
                f"forwarded={forwarded}B; elapsed={time.monotonic() - started:.1f}s; "
                f"code={error_code}; retry_after={retry_delay:g}s; skipped_events={parser.skipped}; not replayed")
            finish_upstream(conn, resp, outcome == "eof", watch)

    def _deliver_buffered(self, status, resp_headers, data):
        started = time.monotonic()
        terminal = "none"
        error_code = "none"
        retry_delay = 0.0
        parser = SSEFrames(max_bytes=262144)
        has_ctype = any(k.lower() == "content-type" for k, _ in resp_headers.items())
        inspect_sse = ((not has_ctype or any(k.lower() == "content-type" and "text/event-stream" in v.lower()
                                             for k, v in resp_headers.items()))
                       and not any(k.lower() == "content-encoding" and v.lower() not in ("", "identity")
                                   for k, v in resp_headers.items()))
        if inspect_sse:
            for payload in parser.feed(data + b"\n\n"):
                kind, error = event_details(payload)
                if kind in ("response.completed", "response.failed", "response.incomplete",
                            "response.error", "error"):
                    terminal = kind
                    code = error.get("code")
                    error_code = ("none" if kind == "response.completed" else
                                  code if isinstance(code, str) and code in OVERLOAD_CODES else "other")
                    retry_delay = event_delay(error)
        out_headers = dict(resp_headers)
        if not has_ctype:
            out_headers["Content-Type"] = "text/event-stream"
        out_headers["Cache-Control"] = "no-cache"
        self._send_simple(status, out_headers, data)
        cport = getattr(self, "client_address", (None, "?"))[1]
        log(f"[{cport}] stream ended: eof; terminal={terminal}; "
            f"forwarded={len(data)}B; elapsed={time.monotonic() - started:.1f}s; "
            f"code={error_code}; retry_after={retry_delay:g}s; skipped_events={parser.skipped}; not replayed")

    def _send_simple(self, status, headers, data):
        self.send_response(status)
        for k, v in headers.items():
            if k.lower() in HOP_BY_HOP:
                continue
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Connection", "close")
        self.close_connection = True
        try:
            self.end_headers()
            self.wfile.write(data)
        except ConnectionError:
            return False
        return True

    do_GET = _proxy
    do_POST = _proxy
    do_PUT = _proxy
    do_DELETE = _proxy
    do_PATCH = _proxy


def parse_upstream(value):
    scheme = "https"
    if value.startswith("http://"):
        scheme, value = "http", value[len("http://"):]
    elif value.startswith("https://"):
        value = value[len("https://"):]
    hostport, _, path = value.partition("/")
    host, _, port = hostport.partition(":")
    port = int(port) if port else (80 if scheme == "http" else 443)
    prefix = "/" + path.strip("/") if path.strip("/") else ""
    return scheme, host, port, prefix


def positive_seconds(value):
    seconds = float(value)
    if not math.isfinite(seconds) or seconds <= 0:
        raise argparse.ArgumentTypeError("must be a finite positive number of seconds")
    return seconds


def main():
    global ARGS
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, default=8787)
    p.add_argument("--upstream", default="chatgpt.com/backend-api/codex")
    p.add_argument("--proxy", default="auto",
                   help="upstream HTTP proxy, 'auto' to track OS system proxy (default), or 'none' for direct")
    p.add_argument("--max-attempts", type=int, default=30)
    p.add_argument("--total-budget", type=float, default=300.0)
    p.add_argument("--backoff-base", type=float, default=1.0)
    p.add_argument("--backoff-max", type=float, default=8.0)
    p.add_argument("--commit-deadline", type=float, default=120.0,
                   help="max seconds to hold the stream head while deciding to retry")
    p.add_argument("--buffer-response", action="store_true",
                   help="buffer a complete SSE response before forwarding so late overloads can be retried")
    p.add_argument("--buffer-timeout", type=positive_seconds, default=120.0,
                   help="in --buffer-response mode, start forwarding after this many seconds (default: 120)")
    p.add_argument("--buffer-limit", type=int, default=64 * 1024 * 1024,
                   help="maximum SSE response bytes held in --buffer-response mode (default: 64 MiB)")
    p.add_argument("--prelude-limit", type=int, default=4194304,
                   help="maximum buffered SSE head in bytes before conservative commit (default: 4 MiB)")
    p.add_argument("--timeout", type=float, default=600.0)
    p.add_argument("--stream-idle-timeout", type=positive_seconds, default=None,
                   help="max seconds without upstream bytes in an SSE response (default: --timeout); "
                        "closes stalled streams without replaying the POST")
    p.add_argument("--log", default="")
    p.add_argument("--identity-file", default="", help="local key for installer readiness verification")
    p.add_argument("--codex-config", default="",
                   help="explicit config.toml path for the embedded config guard (default: $CODEX_HOME or ~/.codex)")
    p.add_argument("--no-config-guard", action="store_true",
                   help="disable automatic config.toml restoration when external account switchers strip openai_base_url")
    ARGS = p.parse_args()
    if not 1 <= ARGS.prelude_limit <= 16 * 1024 * 1024:
        p.error("--prelude-limit must be 1..16777216 bytes")
    if not 1 <= ARGS.buffer_limit <= 256 * 1024 * 1024:
        p.error("--buffer-limit must be 1..268435456 bytes")
    ARGS.identity_key = b""
    with open(__file__, "rb") as f:
        ARGS.relay_digest = hashlib.sha256(f.read()).hexdigest()
    if ARGS.identity_file:
        with open(ARGS.identity_file, "rb") as f:
            ARGS.identity_key = f.read()
        if len(ARGS.identity_key) != 32:
            p.error("invalid relay identity key")

    if ARGS.log and os.path.exists(ARGS.log):
        try:
            LOG_SIZE[0] = os.path.getsize(ARGS.log)
        except OSError:
            LOG_SIZE[0] = 0
    ARGS.upstream_scheme, ARGS.upstream_host, ARGS.upstream_port, ARGS.upstream_prefix = (
        parse_upstream(ARGS.upstream)
    )
    raw_proxy = (ARGS.proxy or "").strip()
    if raw_proxy.lower() in ("none", "direct", "off"):
        ARGS.proxy = "none"
        proxy_desc = "direct (proxy disabled)"
    elif raw_proxy.lower() in ("", "auto"):
        ARGS.proxy = "auto"
        cur_sys = detect_system_proxy()
        proxy_desc = f"auto (system={cur_sys})"
    else:
        parsed_p = parse_proxy_addr(raw_proxy)
        if not parsed_p:
            p.error(f"invalid --proxy value: {raw_proxy}")
        ARGS.proxy = parsed_p
        proxy_desc = f"{parsed_p} (with system-proxy fallback)"

    srv = LocalRelayServer(("127.0.0.1", ARGS.port), Handler)
    response_desc = (f"buffered/{ARGS.buffer_timeout:g}s/{ARGS.buffer_limit}B"
                     if ARGS.buffer_response else "streaming")
    log(f"relay listening on 127.0.0.1:{ARGS.port} -> {ARGS.upstream_scheme}://{ARGS.upstream} "
        f"via {proxy_desc}; response={response_desc}")
    srv.daemon_threads = True
    if not ARGS.no_config_guard:
        scripts_dir = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "scripts")
        if os.path.isfile(os.path.join(scripts_dir, "guard_config.py")):
            def _embedded_guard():
                try:
                    if scripts_dir not in sys.path:
                        sys.path.insert(0, scripts_dir)
                    import configure_codex as _cc
                    import guard_config as _gc
                    from pathlib import Path as _Path
                    cfg_p = (_Path(ARGS.codex_config).resolve()
                             if getattr(ARGS, "codex_config", "")
                             else _cc.default_path().resolve())
                    log_p = _Path(ARGS.log).resolve() if ARGS.log else None
                    last_ns = -1
                    while True:
                        time.sleep(0.4)
                        try:
                            st_ns = cfg_p.stat().st_mtime_ns
                        except OSError:
                            continue
                        if st_ns != last_ns:
                            time.sleep(0.2)
                            _gc.check_and_restore(cfg_p, log_p, require_listener=False)
                            try:
                                last_ns = cfg_p.stat().st_mtime_ns
                            except OSError:
                                pass
                except Exception:
                    pass
            threading.Thread(target=_embedded_guard, daemon=True).start()
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()
        TUNNELS.close()


if __name__ == "__main__":
    sys.exit(main())
