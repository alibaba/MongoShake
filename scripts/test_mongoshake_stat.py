#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""Regression test for scripts/mongoshake-stat.

Runs the real tool against a local /repl endpoint and asserts the string-valued
columns are rendered. Guards two failures that a --help smoke test cannot see:
a str-only type check drops those columns on Python 2, and json.loads on bytes
raises TypeError before Python 3.6.

Run with either interpreter: python2 scripts/test_mongoshake_stat.py
"""
from __future__ import print_function

import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest

try:
    from http.server import HTTPServer, BaseHTTPRequestHandler
except ImportError:
    from BaseHTTPServer import HTTPServer, BaseHTTPRequestHandler

SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "mongoshake-stat")

REPL = {
    "who": "mongoshake-collector",
    "tag": ",deadbeef,release,go1.18.3,2026-01-01_00:00:00",
    "replset": "rs0",
    "logs_get": 152235, "logs_repl": 85447, "logs_success": 85447, "tps": 0,
    "lsn": {"unix": 1751998421, "time": "2026-01-01 00:00:00", "ts": "7524775920838639618"},
    "lsn_ack": {"unix": 1751998421, "time": "2026-01-01 00:00:00", "ts": "7524775920838639618"},
    "lsn_ckpt": {"unix": 1751999717, "time": "2026-01-01 00:00:00", "ts": "7524781487116255233"},
    "now": {"unix": 1751999800, "time": "2026-01-01 00:00:00"},
    "log_size_avg": "466.00B", "log_size_max": "4.21KB", "fetcher_status": "normal",
}

STRING_FIELDS = [("replset", "rs0"), ("log_size_avg", "466.00B"),
                 ("log_size_max", "4.21KB"), ("fetcher_status", "normal")]


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        body = json.dumps(REPL if self.path == "/repl" else {}).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


class MongoshakeStatTest(unittest.TestCase):
    def test_string_columns_are_rendered(self):
        server = HTTPServer(("127.0.0.1", 0), Handler)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever)
        thread.daemon = True
        thread.start()
        out = tempfile.TemporaryFile()
        try:
            proc = subprocess.Popen(
                [sys.executable, "-u", SCRIPT, "--port=%d" % port],
                stdout=out, stderr=subprocess.STDOUT, env=dict(os.environ, TERM="dumb"))
            time.sleep(3)
            running = proc.poll() is None
            if running:
                proc.kill()
            proc.wait()
            out.seek(0)
            text = out.read().decode("utf-8", "replace")
        finally:
            server.shutdown()
            server.server_close()
            out.close()
        self.assertTrue(running, "tool exited early:\n%s" % text)
        for column, value in STRING_FIELDS:
            self.assertIn(column, text, "column %r missing:\n%s" % (column, text))
            # the banner prints column names before any row, so names alone prove nothing
            self.assertIn(value, text, "value %r for %r missing:\n%s" % (value, column, text))


if __name__ == "__main__":
    unittest.main()