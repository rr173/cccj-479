# -*- coding: utf-8 -*-
"""极简 JSON HTTP 服务框架(仅标准库),供编目/阅卷两个独立服务共用。"""
import json
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class Router:
    def __init__(self):
        self.routes = []

    def add(self, method, pattern, fn):
        rx = re.compile('^' + re.sub(r'\{(\w+)\}', r'(?P<\1>[^/]+)', pattern) + '$')
        self.routes.append((method, rx, fn))

    def dispatch(self, method, path, body):
        for m, rx, fn in self.routes:
            if m != method:
                continue
            mt = rx.match(path)
            if mt:
                return fn(body, **mt.groupdict())
        return 404, {'error': 'not found: %s %s' % (method, path)}


def make_handler(router):
    class H(BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'

        def _handle(self):
            try:
                ln = int(self.headers.get('Content-Length') or 0)
            except ValueError:
                ln = 0
            raw = self.rfile.read(ln) if ln else b''
            try:
                body = json.loads(raw) if raw else {}
            except Exception:
                return self._send(400, {'error': 'bad json'})
            try:
                code, resp = router.dispatch(self.command, self.path.split('?')[0], body)
            except Exception as e:  # 服务内部错误以 500 返回,不崩溃
                code, resp = 500, {'error': str(e)}
            self._send(code, resp)

        def _send(self, code, resp):
            data = json.dumps(resp, ensure_ascii=False).encode()
            self.send_response(code)
            self.send_header('Content-Type', 'application/json; charset=utf-8')
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        do_GET = _handle
        do_POST = _handle

        def log_message(self, *a):
            pass

    return H


def serve(router, port):
    srv = ThreadingHTTPServer(('127.0.0.1', port), make_handler(router))
    srv.daemon_threads = True
    srv.serve_forever()
