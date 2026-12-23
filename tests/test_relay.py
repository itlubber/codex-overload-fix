"""Isolated HTTP tests for retry, streaming, privacy and local identity."""
import argparse
import concurrent.futures
import contextlib
import hashlib
import http.client
import importlib.util
import io
import json
import os
import socket
import ssl
import shutil
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import types
import unittest
from unittest import mock
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location('relay', ROOT / 'relay' / 'relay.py')
relay = importlib.util.module_from_spec(spec)
spec.loader.exec_module(relay)
spec = importlib.util.spec_from_file_location('identity', ROOT / 'relay' / 'identity.py')
identity = importlib.util.module_from_spec(spec)
spec.loader.exec_module(identity)


class MockUpstream(BaseHTTPRequestHandler):
    queued = []
    calls = 0
    retry_delay = '0'

    def log_message(self, *args):
        pass

    def do_POST(self):
        self.request_body = self.rfile.read(int(self.headers.get('Content-Length', 0)))
        type(self).calls += 1
        status, content_type, payload = type(self).queued.pop(0)
        if callable(payload):
            payload(self)
            return
        self.send_response(status)
        self.send_header('Content-Type', content_type)
        self.send_header('Retry-After', type(self).retry_delay)
        self.send_header('Content-Length', str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


def event(value):
    return b'data: ' + json.dumps(value).encode() + b'\n\n'


def tls_contexts(tmp):
    git_openssl = Path(r'C:\Program Files\Git\usr\bin\openssl.exe')
    openssl = str(git_openssl) if git_openssl.exists() else shutil.which('openssl')
    if not openssl:
        raise unittest.SkipTest('openssl not available for disposable TLS fixture')
    cert, key = Path(tmp) / 'cert.pem', Path(tmp) / 'key.pem'
    subprocess.run([openssl, 'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-subj', '/CN=localhost',
                    '-days', '1', '-out', str(cert), '-keyout', str(key)],
                   check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=30)
    server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server.load_cert_chain(cert, key)
    return server, ssl.create_default_context(cafile=str(cert))


class RelayStartupTests(unittest.TestCase):
    def test_stream_idle_timeout_requires_positive_finite_seconds(self):
        for value in ('0', '-1', 'nan', 'inf', '-inf'):
            with self.subTest(value=value), self.assertRaises(argparse.ArgumentTypeError):
                relay.positive_seconds(value)
        self.assertEqual(relay.positive_seconds('0.25'), 0.25)

    def test_startup_never_waits_for_reverse_dns(self):
        with mock.patch('socket.getfqdn', side_effect=AssertionError('unexpected reverse DNS')):
            server = relay.LocalRelayServer(('127.0.0.1', 0), relay.Handler)
            try:
                self.assertEqual(server.server_name, '127.0.0.1')
                self.assertGreater(server.server_port, 0)
            finally:
                server.server_close()


class RelayTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.upstream = relay.LocalRelayServer(('127.0.0.1', 0), MockUpstream)
        cls.server = relay.LocalRelayServer(('127.0.0.1', 0), relay.Handler)
        for server in (cls.upstream, cls.server):
            threading.Thread(target=server.serve_forever, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        for server in (cls.upstream, cls.server):
            server.shutdown()
            server.server_close()

    def setUp(self):
        MockUpstream.calls = 0
        MockUpstream.retry_delay = '0'
        MockUpstream.queued = []
        relay.ARGS = types.SimpleNamespace(
            upstream_host='127.0.0.1', upstream_port=self.upstream.server_port,
            upstream_scheme='http', upstream_prefix='', proxy=None, log='',
            total_budget=3, max_attempts=1, timeout=2, commit_deadline=2,
            buffer_response=False, buffer_timeout=1, buffer_limit=1024 * 1024,
            backoff_max=0, backoff_base=0, identity_key=b'', relay_digest='')

    def request(self):
        conn = http.client.HTTPConnection('127.0.0.1', self.server.server_port, timeout=5)
        conn.request('POST', '/responses', b'{}')
        resp = conn.getresponse()
        result = resp.status, dict(resp.getheaders()), resp.read()
        conn.close()
        return result

    def test_retries_overload_before_output(self):
        overload = event({'type': 'error', 'error': {'code': 'server_is_overloaded'}})
        ok = event({'type': 'response.output_text.delta', 'delta': 'test'})
        MockUpstream.queued = [(200, 'text/event-stream', overload), (200, 'text/event-stream', ok)]
        relay.ARGS.max_attempts = 2
        status, _, body = self.request()
        self.assertEqual((status, body, MockUpstream.calls), (200, ok, 2))

    def test_buffered_response_retries_overload_after_output(self):
        relay.ARGS.buffer_response = True
        relay.ARGS.buffer_timeout = 1
        relay.ARGS.max_attempts = 2
        first = event({'type': 'response.output_text.delta', 'delta': 'discard me'})
        overload = event({'type': 'error', 'error': {'code': 'server_is_overloaded'}})
        second = event({'type': 'response.output_text.delta', 'delta': 'kept'})
        complete = event({'type': 'response.completed'})
        MockUpstream.queued = [
            (200, 'text/event-stream', first + overload),
            (200, 'text/event-stream', second + complete),
        ]
        status, _, body = self.request()
        self.assertEqual((status, body, MockUpstream.calls), (200, second + complete, 2))

    def test_buffered_response_without_content_type_sets_event_stream_and_retries_unterminated_overload(self):
        relay.ARGS.buffer_response = True
        relay.ARGS.buffer_timeout = 1
        relay.ARGS.max_attempts = 2
        first = event({'type': 'response.output_text.delta', 'delta': 'discard me'})
        unterminated_overload = b'data: {"type":"error","error":{"code":"server_is_overloaded"}}\n'
        second = event({'type': 'response.output_text.delta', 'delta': 'kept'})
        complete = event({'type': 'response.completed'})

        def omit_ctype_first(handler):
            handler.send_response(200)
            handler.end_headers()
            handler.wfile.write(first + unterminated_overload)
            handler.wfile.flush()

        def omit_ctype_second(handler):
            handler.send_response(200)
            handler.end_headers()
            handler.wfile.write(second + complete)
            handler.wfile.flush()

        MockUpstream.queued = [
            (200, 'text/event-stream', omit_ctype_first),
            (200, 'text/event-stream', omit_ctype_second),
        ]
        status, headers, body = self.request()
        self.assertEqual((status, body, MockUpstream.calls), (200, second + complete, 2))
        self.assertIn('text/event-stream', headers.get('Content-Type', ''))

    def test_buffer_timeout_commits_existing_bytes_and_continues_stream(self):
        relay.ARGS.buffer_response = True
        relay.ARGS.buffer_timeout = 0.2
        relay.ARGS.timeout = 2
        head = event({'type': 'response.output_text.delta', 'delta': 'head'})
        tail = event({'type': 'response.completed'})

        def slow_stream(handler):
            handler.send_response(200)
            handler.send_header('Content-Type', 'text/event-stream')
            handler.end_headers()
            handler.wfile.write(head)
            handler.wfile.flush()
            time.sleep(0.45)
            handler.wfile.write(tail)
            handler.wfile.flush()

        MockUpstream.queued = [(200, 'text/event-stream', slow_stream)]
        status, _, body = self.request()
        self.assertEqual((status, body, MockUpstream.calls), (200, head + tail, 1))

    def test_buffer_timeout_with_no_bytes_starts_the_response(self):
        relay.ARGS.buffer_response = True
        relay.ARGS.buffer_timeout = 0.2
        relay.ARGS.timeout = 2
        payload = event({'type': 'response.completed'})

        def delayed_stream(handler):
            handler.send_response(200)
            handler.send_header('Content-Type', 'text/event-stream')
            handler.end_headers()
            time.sleep(0.45)
            handler.wfile.write(payload)
            handler.wfile.flush()

        MockUpstream.queued = [(200, 'text/event-stream', delayed_stream)]
        status, _, body = self.request()
        self.assertEqual((status, body, MockUpstream.calls), (200, payload, 1))

    def check_chunked_handoff(self, before, after, expected):
        relay.ARGS.buffer_response = True
        relay.ARGS.buffer_timeout = 0.25
        relay.ARGS.max_attempts = 3
        request = b'{"model":"test-model","reasoning":{"effort":"high"},"stream":true}'
        received = []
        release = threading.Event()
        head = event({'type': 'response.created', 'response': {'output': []}})

        def slow_stream(handler):
            received.append((handler.path, handler.request_body))
            handler.send_response(200)
            handler.send_header('Content-Type', 'text/event-stream')
            handler.send_header('Transfer-Encoding', 'chunked')
            handler.end_headers()
            handler.wfile.write(b'%x\r\n' % len(head) + head + b'\r\n' + before)
            if release.wait(3):
                handler.wfile.write(after)

        MockUpstream.queued = [(200, 'text/event-stream', slow_stream)] * 3
        conn = http.client.HTTPConnection('127.0.0.1', self.server.server_port, timeout=2)
        with contextlib.closing(conn):
            conn.request('POST', '/responses', request)
            try:
                resp = conn.getresponse()
                self.assertEqual(resp.status, 200)
                self.assertEqual(resp.read(len(head)), head)
            finally:
                release.set()
            self.assertEqual(resp.read(), expected)
        self.assertEqual(received, [('/responses', request)])

    def test_buffer_timeout_preserves_chunked_compaction_stream(self):
        tail = event({'type': 'response.output_item.done',
                      'item': {'type': 'compaction', 'encrypted_content': 'opaque'}})
        tail += event({'type': 'response.completed'})
        wire = b'%x\r\n' % len(tail) + tail + b'\r\n0\r\n\r\n'

        # Pause after a chunk or partway through the next size line. The
        # client must see the prefix before the upstream sends the rest.
        for split in (0, 1):
            with self.subTest(split=split):
                self.check_chunked_handoff(wire[:split], wire[split:], tail)

    def test_buffer_timeout_forwards_late_overload_without_replay(self):
        error = event({'type': 'error', 'error': {'code': 'server_is_overloaded'}})
        self.check_chunked_handoff(b'', b'%x\r\n' % len(error) + error + b'\r\n0\r\n\r\n', error)

    def test_buffer_timeout_then_invalid_chunk_has_no_second_response(self):
        self.check_chunked_handoff(b'', b'broken\r\n', b'')

    def test_large_lifecycle_echo_can_retry_before_output(self):
        setup = event({'type': 'response.created', 'response': {'output': [], 'tools': 'x' * 817000}})
        refused = event({'type': 'error', 'error': {'code': 'server_is_overloaded'}})
        ok = event({'type': 'response.output_text.delta', 'delta': 'test'})
        MockUpstream.queued = [(200, 'text/event-stream', setup + refused), (200, 'text/event-stream', ok)]
        relay.ARGS.max_attempts = 2
        self.assertEqual(self.request()[2], ok)
        self.assertEqual(MockUpstream.calls, 2)

    def test_large_lifecycle_with_output_is_never_retried(self):
        setup = event({'type': 'response.created', 'response': {'output': [{'text': 'already generated'}], 'tools': 'x' * 817000}})
        refused = event({'type': 'error', 'error': {'code': 'server_is_overloaded'}})
        MockUpstream.queued = [(200, 'text/event-stream', setup + refused)]
        relay.ARGS.max_attempts = 2
        self.assertEqual(self.request()[2], setup + refused)
        self.assertEqual(MockUpstream.calls, 1)

    def test_prelude_cap_is_logged_and_diagnostics_recover_after_large_frame(self):
        relay.ARGS.prelude_limit = 262144
        relay.ARGS.max_attempts = 3
        setup = event({'type': 'response.created', 'response': {'output': [], 'tools': 'PRIVATE' * 120000}})
        refused = event({'type': 'response.failed', 'response': {'error': {
            'code': 'server_is_overloaded', 'message': 'PRIVATE_ERROR',
            'headers': {'retry-after': '355', 'retry-after-ms': '355000'}}}})
        MockUpstream.queued = [(200, 'text/event-stream', setup + refused)]
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            self.assertEqual(self.request()[2], setup + refused)
        self.assertEqual(MockUpstream.calls, 1)
        self.assertIn('prelude_cap_hit limit=262144B', output.getvalue())
        self.assertIn('terminal=response.failed', output.getvalue())
        self.assertIn('code=server_is_overloaded; retry_after=355s; skipped_events=1', output.getvalue())
        self.assertNotIn('PRIVATE', output.getvalue())

    def test_embedded_long_sse_retry_hint_is_ignored_for_fast_retry_without_header_leak(self):
        for kind in ('error', 'response.failed'):
            with self.subTest(kind=kind):
                error = {'code': 'server_is_overloaded', 'headers': {'retry-after-ms': '355000'}}
                doc = {'type': kind, 'error': error} if kind == 'error' else {'type': kind, 'response': {'error': error}}
                payload = event(doc)
                ok = event({'type': 'response.completed'})
                MockUpstream.calls = 0
                MockUpstream.queued = [(200, 'text/event-stream', payload), (200, 'text/event-stream', ok)]
                relay.ARGS.max_attempts = 2
                relay.ARGS.total_budget = 1.0
                started = time.monotonic()
                status, headers, body = self.request()
                self.assertEqual((status, body, MockUpstream.calls), (200, ok, 2))
                self.assertNotIn('retry-after-ms', {k.lower() for k in headers})
                self.assertLess(time.monotonic() - started, 1)

    def test_unknown_error_code_is_not_logged(self):
        payload = event({'type': 'response.failed', 'response': {'error': {'code': 'PRIVATE_CODE'}}})
        MockUpstream.queued = [(200, 'text/event-stream', payload)]
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            self.assertEqual(self.request()[2], payload)
        self.assertIn('code=other', output.getvalue())
        self.assertNotIn('PRIVATE_CODE', output.getvalue())

    def stalled_stream(self, head):
        def send(handler):
            handler.send_response(200)
            handler.send_header('Content-Type', 'text/event-stream')
            handler.end_headers()
            handler.wfile.write(head)
            handler.wfile.flush()
            handler.connection.settimeout(3)
            # Wait until the relay closes; never call a real model.
            with contextlib.suppress(OSError):
                handler.connection.recv(1)
        return send

    def test_idle_setup_stream_returns_504_without_replaying(self):
        relay.ARGS.stream_idle_timeout = 0.2
        relay.ARGS.max_attempts = 3
        for head in (b'', event({'type': 'response.created', 'response': {'output': []}})):
            with self.subTest(head=head):
                MockUpstream.calls = 0
                MockUpstream.queued = [(200, 'text/event-stream', self.stalled_stream(head))]
                output = io.StringIO()
                started = time.monotonic()
                with contextlib.redirect_stdout(output):
                    status, _, body = self.request()
                self.assertEqual(status, 504)
                self.assertIn(b'not replayed', body)
                self.assertEqual(MockUpstream.calls, 1)
                self.assertLess(time.monotonic() - started, 1.5)
                self.assertIn('upstream idle timeout', output.getvalue())

    def test_idle_committed_stream_closes_without_replay_or_private_logs(self):
        relay.ARGS.stream_idle_timeout = 0.2
        relay.ARGS.max_attempts = 3
        head = event({'type': 'response.reasoning_text.delta', 'delta': 'SYNTHETIC_PRIVATE_CONTENT'})
        MockUpstream.queued = [(200, 'text/event-stream', self.stalled_stream(head))]
        output = io.StringIO()
        started = time.monotonic()
        with contextlib.redirect_stdout(output):
            status, _, body = self.request()
        self.assertEqual((status, body, MockUpstream.calls), (200, head, 1))
        self.assertLess(time.monotonic() - started, 1.5)
        self.assertIn('stream ended: upstream idle timeout; terminal=none', output.getvalue())
        self.assertNotIn('SYNTHETIC_PRIVATE_CONTENT', output.getvalue())

    def test_idle_timeout_resets_on_activity_instead_of_limiting_total_stream(self):
        relay.ARGS.stream_idle_timeout = 0.3
        head = event({'type': 'response.output_text.delta', 'delta': 'test'})
        tail = event({'type': 'response.completed'})
        def active(handler):
            handler.send_response(200)
            handler.send_header('Content-Type', 'text/event-stream')
            handler.end_headers()
            for chunk in (head, head, head, head, tail):
                handler.wfile.write(chunk)
                handler.wfile.flush()
                time.sleep(0.1)
        MockUpstream.queued = [(200, 'text/event-stream', active)]
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            status, _, body = self.request()
        self.assertEqual((status, body, MockUpstream.calls), (200, head * 4 + tail, 1))
        self.assertIn('stream ended: eof; terminal=response.completed', output.getvalue())

    def test_truncated_chunked_stream_is_logged_and_not_replayed(self):
        head = event({'type': 'response.output_text.delta', 'delta': 'test'})
        def truncated(handler):
            handler.send_response(200)
            handler.send_header('Content-Type', 'text/event-stream')
            handler.send_header('Transfer-Encoding', 'chunked')
            handler.end_headers()
            handler.wfile.write(('%x\r\n' % len(head)).encode() + head + b'\r\n4\r\nx')
        relay.ARGS.max_attempts = 3
        MockUpstream.queued = [(200, 'text/event-stream', truncated)]
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            status, _, body = self.request()
        self.assertEqual((status, body, MockUpstream.calls), (200, head + b'x', 1))
        self.assertIn('stream ended: transport interrupted; terminal=none', output.getvalue())

    def test_stream_idle_override_does_not_change_json_passthrough(self):
        relay.ARGS.stream_idle_timeout = 0.05
        payload = b'{"output":[]}'
        def slow_json(handler):
            handler.send_response(200)
            handler.send_header('Content-Type', 'application/json')
            handler.send_header('Content-Length', str(len(payload)))
            handler.end_headers()
            time.sleep(0.2)
            handler.wfile.write(payload)
        MockUpstream.queued = [(200, 'application/json', slow_json)]
        self.assertEqual(self.request()[2], payload)

    def test_websocket_upgrade_declined_locally_for_http_fallback(self):
        conn = http.client.HTTPConnection('127.0.0.1', self.server.server_port, timeout=2)
        conn.request('GET', '/responses', headers={'Connection': 'Upgrade', 'Upgrade': 'websocket',
                                                  'Authorization': 'Bearer synthetic-local-only'})
        response = conn.getresponse()
        self.assertEqual(response.status, 426)
        self.assertIn(b'HTTP/SSE', response.read())
        conn.close()
        self.assertEqual(MockUpstream.calls, 0)

    def test_exhausted_429_preserves_status_headers_and_body(self):
        MockUpstream.retry_delay = '17'
        MockUpstream.queued = [(429, 'application/json', b'{"error":"rate limited"}')]
        status, headers, body = self.request()
        self.assertEqual(status, 429)
        self.assertEqual(headers['Content-Type'], 'application/json')
        self.assertEqual(headers['Retry-After'], '17')
        self.assertEqual(body, b'{"error":"rate limited"}')

    def test_exhausted_sse_overload_preserves_event(self):
        payload = event({'type': 'error', 'error': {'code': 'server_is_overloaded'}})
        MockUpstream.queued = [(200, 'text/event-stream', payload)]
        self.assertEqual(self.request()[2], payload)

    def test_event_text_is_not_logged(self):
        payload = event({'type': 'response.output_text.delta', 'delta': 'SYNTHETIC_PRIVATE_CONTENT'})
        MockUpstream.queued = [(200, 'text/event-stream', payload)]
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            self.assertEqual(self.request()[2], payload)
        self.assertNotIn('SYNTHETIC_PRIVATE_CONTENT', output.getvalue())

    def test_committed_stream_does_not_drop_text_or_retry(self):
        class Handler(relay.Handler):
            def __init__(self): self.wfile = io.BytesIO()
            def send_response(self, *args): pass
            def send_header(self, *args): pass
            def end_headers(self): pass
        class Connection:
            def close(self): pass
        class Response:
            def __init__(self, chunk): self.chunks = [chunk, b'']
            def read1(self, size): return self.chunks.pop(0)
        prelude = event({'type': 'response.reasoning_summary_text.delta', 'delta': 'thinking'})
        chunk = event({'type': 'response.output_text.delta', 'delta': 'hello'}) + event({'type': 'error', 'error': {'code': 'server_is_overloaded'}})
        handler = Handler()
        relay.Handler._stream_back(handler, {}, prelude, Connection(), Response(chunk))
        self.assertEqual(handler.wfile.getvalue(), prelude + chunk)

    def test_valid_json_passes_once_with_content_type(self):
        payload = b'{"id":"synthetic","output":[]}'
        MockUpstream.queued = [(200, 'application/json', payload)]
        relay.ARGS.max_attempts = 3
        status, headers, body = self.request()
        self.assertEqual((status, body, MockUpstream.calls), (200, payload, 1))
        self.assertEqual(headers['Content-Type'], 'application/json')

    def test_tool_image_and_unknown_output_never_replayed(self):
        for kind in ('response.function_call_arguments.delta',
                     'response.image_generation_call.partial_image',
                     'response.reasoning_text.delta', 'future.output.event'):
            with self.subTest(kind=kind):
                MockUpstream.calls = 0
                payload = event({'type': kind, 'delta': 'synthetic'}) + event({'type': 'error', 'error': {'code': 'server_is_overloaded'}})
                MockUpstream.queued = [(200, 'text/event-stream', payload)]
                relay.ARGS.max_attempts = 3
                self.assertEqual(self.request()[2], payload)
                self.assertEqual(MockUpstream.calls, 1)

    def test_multiline_crlf_sse_overload_retries(self):
        overload = b'data: {"type":"response.error",\r\ndata: "error":{"code":"server_is_overloaded"}}\r\n\r\n'
        output = event({'type': 'response.completed'})
        MockUpstream.queued = [(200, 'text/event-stream', overload), (200, 'text/event-stream', output)]
        relay.ARGS.max_attempts = 2
        self.assertEqual(self.request()[2], output)
        self.assertEqual(MockUpstream.calls, 2)

    def test_quota_error_does_not_retry_even_if_message_mentions_overload(self):
        payload = event({'type': 'error', 'error': {'code': 'insufficient_quota', 'message': 'overloaded'}})
        MockUpstream.queued = [(200, 'text/event-stream', payload)]
        relay.ARGS.max_attempts = 3
        self.assertEqual(self.request()[2], payload)
        self.assertEqual(MockUpstream.calls, 1)

    def test_retry_after_outlives_budget_preserves_error_without_resend(self):
        MockUpstream.retry_delay = '17'
        MockUpstream.queued = [(429, 'application/json', b'{"error":"rate limited"}')]
        relay.ARGS.max_attempts = 3
        relay.ARGS.total_budget = 0.2
        started = time.monotonic()
        status, headers, body = self.request()
        self.assertEqual((status, MockUpstream.calls), (429, 1))
        self.assertEqual(headers['Retry-After'], '17')
        self.assertLess(time.monotonic() - started, 2)

    def test_identity_rejects_other_key_and_non_relay_listener(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'key'
            other = Path(tmp) / 'other'
            relay.ARGS.identity_key = identity.init(path)
            identity.init(other)
            relay.ARGS.relay_digest = hashlib.sha256((ROOT / 'relay' / 'relay.py').read_bytes()).hexdigest()
            self.assertTrue(identity.check(path, self.server.server_port, ROOT / 'relay' / 'relay.py'))
            self.assertFalse(identity.check(other, self.server.server_port, ROOT / 'relay' / 'relay.py'))
            self.assertFalse(identity.check(path, self.upstream.server_port, ROOT / 'relay' / 'relay.py'))
            different = Path(tmp) / 'changed.py'
            different.write_text('changed')
            self.assertFalse(identity.check(path, self.server.server_port, different))


class ProxyTunnelTests(unittest.TestCase):
    """Exercise real HTTP CONNECT, TLS and HTTP/1.1 framing on loopback."""

    @classmethod
    def setUpClass(cls):
        with tempfile.TemporaryDirectory() as tmp:
            context, cls.client_context = tls_contexts(tmp)

        class Origin(BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'

            def log_message(self, *args):
                pass

            def do_POST(self):
                body = self.rfile.read(int(self.headers.get('Content-Length', 0)))
                cls.requests.append((self.client_address, self.path, body))
                if body == b'{"model":"slow"}':
                    cls.in_flight.set()
                    cls.release.wait(3)
                if body == b'{"model":"disconnect"}':
                    self.close_connection = True
                    return
                self.send_response(200)
                if body == b'{"model":"close"}':
                    self.send_header('Connection', 'close')
                self.send_header('Content-Type', 'text/event-stream')
                self.send_header('Transfer-Encoding', 'chunked')
                self.end_headers()
                payload = event({'type': 'response.completed', 'response': json.loads(body)})
                self.wfile.write(b'%x\r\n' % len(payload) + payload + b'\r\n0\r\n\r\n')
                if body == b'{"model":"stale"}':
                    self.close_connection = True
                    self.connection.shutdown(socket.SHUT_RDWR)
                    cls.peer_closed.set()

            def do_GET(self):
                cls.requests.append((self.client_address, self.path, b''))
                self.send_response(200)
                self.send_header('Content-Length', '2')
                self.end_headers()
                self.wfile.write(b'{}')

        class Tunnel(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_CONNECT(self):
                cls.tunnels.append(self.path)
                self.send_response(200)
                self.end_headers()
                if cls.drop_first and len(cls.tunnels) == 1:
                    # The proxy accepts CONNECT, then fails to dial its node.
                    self.connection.recv(4096)
                    self.close_connection = True
                    return
                with context.wrap_socket(self.connection, server_side=True) as tls:
                    Origin(tls, self.client_address, self.server)

        cls.proxy = relay.LocalRelayServer(('127.0.0.1', 0), Tunnel)
        cls.local = relay.LocalRelayServer(('127.0.0.1', 0), relay.Handler)
        for server in (cls.proxy, cls.local):
            threading.Thread(target=server.serve_forever, daemon=True).start()
            cls.addClassCleanup(server.server_close)
            cls.addClassCleanup(server.shutdown)

    def setUp(self):
        type(self).requests = []
        type(self).tunnels = []
        type(self).drop_first = False
        type(self).peer_closed = threading.Event()
        type(self).in_flight = threading.Event()
        type(self).release = threading.Event()
        relay.ARGS = types.SimpleNamespace(
            upstream_host='localhost', upstream_port=443, upstream_scheme='https',
            upstream_prefix='', log='', total_budget=5, max_attempts=3, timeout=3,
            commit_deadline=3, buffer_response=True, buffer_timeout=3,
            backoff_max=0, backoff_base=0, identity_key=b'', relay_digest='')
        for patch in (mock.patch.object(relay, 'TUNNELS', relay.IdleTunnels()),
                      mock.patch.object(relay, 'resolve_proxy', return_value=self.proxy.server_address),
                      mock.patch.object(ssl, '_create_default_https_context', return_value=self.client_context)):
            patch.start()
            self.addCleanup(patch.stop)
        self.addCleanup(relay.TUNNELS.close)

    def call(self, model, account='one'):
        client = http.client.HTTPConnection(*self.local.server_address, timeout=6)
        with contextlib.closing(client):
            headers = {'ChatGPT-Account-Id': account, 'Authorization': 'Bearer synthetic'}
            if model is None:
                client.request('GET', '/models', headers=headers)
            else:
                body = json.dumps({'model': model}, separators=(',', ':')).encode()
                client.request('POST', '/responses', body, headers)
            response = client.getresponse()
            data = response.read()
            if model == 'disconnect':
                self.assertEqual(response.status, 502)
                self.assertIn(b'not replayed', data)
            else:
                self.assertEqual(response.status, 200)
                expected = event({'type': 'response.completed', 'response': {'model': model}})
                self.assertEqual(data, b'{}' if model is None else expected)

    def test_models_buffered_and_streaming_share_one_verified_tunnel(self):
        self.call(None)
        self.call('first')
        relay.ARGS.buffer_response = False
        self.call('second')
        self.call('close')
        self.assertEqual(self.tunnels, ['localhost:443'])
        self.assertEqual([p for _, p, _ in self.requests], ['/models'] + ['/responses'] * 3)

    def test_tls_eof_after_connect_retries_handshake_and_sends_post_once(self):
        type(self).drop_first = True
        self.call('first')
        self.call('close')
        self.assertEqual(len(self.tunnels), 2)
        self.assertEqual([json.loads(body)['model'] for _, _, body in self.requests], ['first', 'close'])

    def test_account_switch_and_connection_close_require_fresh_tunnels(self):
        self.call('first')
        self.call('close', 'two')
        self.call('close', 'two')
        self.call('close')
        clients = [addr for addr, _, _ in self.requests]
        self.assertNotEqual(clients[0], clients[1])
        self.assertNotEqual(clients[1], clients[2])
        self.assertEqual(clients[0], clients[3])

    def test_concurrent_call_cannot_take_an_in_flight_tunnel(self):
        self.call('first')
        with concurrent.futures.ThreadPoolExecutor(1) as pool:
            slow = pool.submit(self.call, 'slow')
            try:
                self.assertTrue(self.in_flight.wait(2))
                self.call('other')
            finally:
                self.release.set()
            slow.result(timeout=4)
        clients = [addr for addr, _, _ in self.requests]
        self.assertEqual(clients[0], clients[1])
        self.assertNotEqual(clients[1], clients[2])

    def test_changed_proxy_cannot_take_previous_proxy_tunnel(self):
        self.call('first')
        with relay.LocalRelayServer(('127.0.0.1', 0), self.proxy.RequestHandlerClass) as other:
            threading.Thread(target=other.serve_forever, daemon=True).start()
            try:
                with mock.patch.object(relay, 'resolve_proxy', return_value=other.server_address):
                    self.call('close')
            finally:
                other.shutdown()
        self.assertEqual(len(self.tunnels), 2)

    def test_post_interrupted_after_send_on_reused_tunnel_is_not_replayed(self):
        self.call('first')
        self.call('disconnect')
        self.call('close')
        self.assertEqual(len(self.requests), 3)
        self.assertEqual(len(self.tunnels), 2)

    def test_peer_closed_idle_tunnel_replaced_before_post(self):
        self.call('stale')
        self.assertTrue(self.peer_closed.wait(2))
        self.call('close')
        self.assertEqual(len(self.tunnels), 2)
        self.assertEqual(len(self.requests), 2)

    def test_expired_tunnel_is_not_used_for_new_post(self):
        with mock.patch.object(relay.TUNNELS, 'ttl', 0):
            self.call('first')
        self.call('close')
        self.assertEqual(len(self.tunnels), 2)

    def test_client_aborting_model_list_does_not_trigger_another_response(self):
        class Disconnected(relay.Handler):
            def __init__(self):
                self.wfile = mock.Mock()
                self.wfile.write.side_effect = ConnectionAbortedError()
                self.request_version = 'HTTP/1.1'
                self.requestline = 'GET /models HTTP/1.1'
                self.command = 'GET'
                self.client_address = ('127.0.0.1', 1)

        handler = Disconnected()
        handler._passthrough('/models', {}, b'')
        self.assertTrue(handler.close_connection)
        self.assertEqual(handler.wfile.write.call_count, 1)
        self.assertEqual(len(self.requests), 1)


class FramingAndCancellationTests(unittest.TestCase):
    def test_bounded_frames_skip_whole_event_and_resume_at_delimiter(self):
        for newline in (b'\n', b'\r', b'\r\n'):
            with self.subTest(newline=newline):
                parser = relay.SSEFrames(max_bytes=64)
                # The embedded data: line must not become a separate event.
                raw = b'data: ' + b'x' * 200 + newline + b'data: fake' + newline * 2 + b'data: next' + newline * 2
                result = []
                for byte in raw:
                    result.extend(parser.feed(bytes([byte])))
                    self.assertLessEqual(len(parser.line) + sum(map(len, parser.data)), 64)
                self.assertEqual(result, [b'next'])
                self.assertEqual(parser.skipped, 1)

    def test_retry_hints_are_finite_and_choose_longest_delay(self):
        self.assertEqual(relay.retry_after({'retry-after': '2', 'Retry-After-Ms': '3500'}), 3.5)
        for value in ('nan', 'inf', '-inf', '-1', 'invalid', {}, [], None):
            self.assertEqual(relay.retry_after({'retry-after-ms': value}), 0)

    def test_frames_across_every_byte_with_all_line_endings(self):
        parser = relay.SSEFrames()
        payload = b'data: {"a":\r\ndata: 1}\r\n\r\n: comment\r\rdata: next\n\n'
        results = []
        for byte in payload:
            results.extend(parser.feed(bytes([byte])))
        self.assertEqual(results, [b'{"a":\n1}', b'next'])

    def test_retry_after_supports_http_date(self):
        with mock.patch.object(relay.time, 'time', return_value=0):
            self.assertEqual(relay.retry_after({'retry-after': 'Thu, 01 Jan 1970 00:00:05 GMT'}), 5)
        self.assertEqual(relay.retry_after({'Retry-After': 'bad'}), 0)

    def run_blocked_attempt(self, cancel=False):
        accepted = threading.Event()
        finished = threading.Event()
        with socket.socket() as listener:
            listener.bind(('127.0.0.1', 0))
            listener.listen()
            port = listener.getsockname()[1]
            def upstream():
                conn, _ = listener.accept()
                with conn:
                    conn.recv(65536)
                    accepted.set()
                    finished.wait(3)
            worker = threading.Thread(target=upstream, daemon=True)
            worker.start()
            started = time.monotonic()
            cancelled = lambda: cancel and accepted.is_set()
            try:
                with mock.patch.object(relay, 'upstream_connection', side_effect=lambda timeout: http.client.HTTPConnection('127.0.0.1', port, timeout=timeout)):
                    result = relay.attempt('/responses', {}, b'{}', 10, started + (2 if cancel else 0.3), cancelled)
                self.assertEqual(result[0], 'passthrough')
                self.assertIn(result[1], (502, 504))
                self.assertLess(time.monotonic() - started, 1.5)
            finally:
                finished.set()
                worker.join(2)

    def test_https_stream_survives_read_polling_and_commit_deadline(self):
        with tempfile.TemporaryDirectory() as tmp:
            context, client_context = tls_contexts(tmp)
            first = event({'type': 'response.output_text.delta', 'delta': 'test'})
            last = event({'type': 'response.completed'})
            class SlowTLS(BaseHTTPRequestHandler):
                def log_message(self, *args): pass
                def do_POST(self):
                    self.rfile.read(int(self.headers.get('Content-Length', 0)))
                    self.send_response(200)
                    self.send_header('Content-Type', 'text/event-stream')
                    self.send_header('Content-Length', str(len(first + last)))
                    self.end_headers()
                    self.wfile.write(first)
                    self.wfile.flush()
                    time.sleep(0.5)
                    self.wfile.write(last)
            server = relay.LocalRelayServer(('127.0.0.1', 0), SlowTLS)
            server.socket = context.wrap_socket(server.socket, server_side=True)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            client_context.check_hostname = False  # isolated localhost fixture certificate
            try:
                with mock.patch.object(relay, 'upstream_connection', side_effect=lambda timeout: http.client.HTTPSConnection('127.0.0.1', server.server_port, timeout=timeout, context=client_context)):
                    mode, status, headers, head, conn, response = relay.attempt('/responses', {}, b'{}', 2, time.monotonic() + 0.4)
                self.assertEqual((mode, status), ('stream', 200))
                try:
                    self.assertEqual(head + response.read(), first + last)
                finally:
                    conn._relay_watch.close()
                    response.close()
                    conn.close()
            finally:
                server.shutdown()
                server.server_close()
                thread.join(2)

    def test_deadline_interrupts_wait_for_headers(self):
        self.run_blocked_attempt()

    def test_cancel_interrupts_wait_for_headers(self):
        self.run_blocked_attempt(cancel=True)


@unittest.skipIf(os.name == 'nt', 'Unix launchers')
class UnixInstallerTests(unittest.TestCase):
    def test_uninstaller_without_editor_does_not_stop_service(self):
        for platform in ('linux', 'mac'):
            with self.subTest(platform=platform), tempfile.TemporaryDirectory() as tmp:
                home = Path(tmp)
                scripts = home / 'scripts'
                scripts.mkdir()
                script = scripts / ('uninstall-' + platform + '.sh')
                script.write_bytes((ROOT / 'scripts' / script.name).read_bytes())
                env = dict(os.environ, HOME=tmp, CODEX_HOME=str(home / 'codex'),
                           XDG_CONFIG_HOME=str(home / 'xdg-config'),
                           XDG_STATE_HOME=str(home / 'xdg-state'))
                run = subprocess.run(['bash', str(script)], env=env, text=True,
                                     stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=30)
                self.assertNotEqual(0, run.returncode, run.stdout)
                self.assertIn('config.toml and the relay were left untouched', run.stdout)

    def test_no_autostart_never_points_config_at_a_dead_port(self):
        for platform in ('linux', 'mac'):
            with self.subTest(platform=platform), tempfile.TemporaryDirectory() as tmp:
                home = Path(tmp)
                codex = home / 'codex'
                codex.mkdir()
                config = codex / 'config.toml'
                config.write_text('model = "keep"\n')
                env = dict(os.environ, HOME=tmp, CODEX_HOME=str(codex),
                           XDG_CONFIG_HOME=str(home / 'xdg-config'),
                           XDG_STATE_HOME=str(home / 'xdg-state'))
                with socket.socket() as sock:
                    sock.bind(('127.0.0.1', 0))
                    port = sock.getsockname()[1]
                run = subprocess.run(['bash', str(ROOT / 'scripts' / ('install-' + platform + '.sh')),
                                      '--port', str(port), '--no-autostart'], env=env,
                                     stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=30)
                self.assertEqual(0, run.returncode, run.stdout)
                self.assertEqual('model = "keep"\n', config.read_text())
                self.assertIn('config.toml was not changed', run.stdout)


if __name__ == '__main__':
    unittest.main()
