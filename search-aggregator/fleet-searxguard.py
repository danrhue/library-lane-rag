#!/usr/bin/env python3
"""Fleet searxguard: reverse proxy in front of a local SearXNG engine.

Enforcement pattern (README "Pipeline enforcement", layer 1): the raw search
backend must not be reachable by lanes/chats/models -- only by the sanctioned
aggregator. This guard owns the public engine port and:

  - forwards requests carrying  X-Fleet-Agg: 1  (the identity header the
    aggregator's http_get attaches to its local-engine calls) to the real
    engine on the internal port;
  - refuses everything else with HTTP 403 and a message pointing at the
    sanctioned search path, logging the refusal with the source address so
    drift becomes a visible incident instead of invisible silence.

Design notes:
  - Pure stdlib, threaded. Fail-open on the guard's own errors: if forwarding
    breaks, the guard reports upstream trouble rather than taking search down.
  - The guard must run as a user that can bind the public port; the real
    engine should bind only the internal/loopback port.
  - Kill-switch: stop the unit (or point AGGREGATOR_SEARXNG straight at the
    engine's internal port) to disable enforcement.

Configuration via environment:
  SEARXGUARD_BIND          bind address            (default 0.0.0.0)
  SEARXGUARD_PORT          public port             (default 8888)
  SEARXGUARD_UPSTREAM      engine host             (default 127.0.0.1)
  SEARXGUARD_UPSTREAM_PORT engine internal port    (default 8889)
  SEARXGUARD_LOG           refusal log file        (default ./fleet-searxguard.log)
  SEARXGUARD_REFUSAL_HINT  text appended to the 403 body (your sanctioned path)
"""
import http.client
import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

UPSTREAM_HOST = os.environ.get("SEARXGUARD_UPSTREAM", "127.0.0.1")
UPSTREAM_PORT = int(os.environ.get("SEARXGUARD_UPSTREAM_PORT", "8889"))
BIND = os.environ.get("SEARXGUARD_BIND", "0.0.0.0")
PORT = int(os.environ.get("SEARXGUARD_PORT", "8888"))
LOG_FILE = os.environ.get("SEARXGUARD_LOG",
                          os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                       "fleet-searxguard.log"))
REFUSAL_HINT = os.environ.get(
    "SEARXGUARD_REFUSAL_HINT",
    "use the sanctioned search aggregator instead")
_log_lock = threading.Lock()


def _refusal_body():
    return {"error": ("refused: this search engine instance is an internal "
                      "engine of the fleet search pipeline only. Direct "
                      "queries are not logged and are a compliance "
                      "violation. %s." % REFUSAL_HINT)}


def _log(msg):
    line = "%s %s\n" % (time.strftime("%Y-%m-%dT%H:%M:%S"), msg)
    try:
        with _log_lock:
            with open(LOG_FILE, "a") as fh:
                fh.write(line)
    except Exception:
        pass


class Guard(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def _refuse(self):
        body = json.dumps(_refusal_body()).encode()
        self.send_response(403)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _forward(self, method):
        length = int(self.headers.get("Content-Length", 0) or 0)
        payload = self.rfile.read(length) if length else None
        try:
            conn = http.client.HTTPConnection(UPSTREAM_HOST, UPSTREAM_PORT,
                                              timeout=30)
            hdrs = {k: v for k, v in self.headers.items()
                    if k.lower() not in ("host", "connection",
                                         "x-fleet-agg")}
            conn.request(method, self.path, body=payload, headers=hdrs)
            resp = conn.getresponse()
            body = resp.read()
            conn.close()
            self.send_response(resp.status)
            for k, v in resp.getheaders():
                if k.lower() in ("transfer-encoding", "connection",
                                 "content-length"):
                    continue
                self.send_header(k, v)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except Exception as e:
            # fail-open: guard problems must not take search down
            _log("forward-error %s %s: %s" % (method, self.path[:120], e))
            try:
                self.send_response(502)
                body = json.dumps(
                    {"error": "searxguard upstream error"}).encode()
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            except Exception:
                pass

    def _handle(self, method):
        if self.headers.get("X-Fleet-Agg") == "1":
            self._forward(method)
            return
        client = self.client_address[0] if self.client_address else "?"
        _log("REFUSED direct query from %s: %s %s"
             % (client, method, self.path[:160]))
        self._refuse()

    def do_GET(self):
        self._handle("GET")

    def do_POST(self):
        self._handle("POST")


def main():
    srv = ThreadingHTTPServer((BIND, PORT), Guard)
    _log("guard started on %s:%d -> upstream %s:%d"
         % (BIND, PORT, UPSTREAM_HOST, UPSTREAM_PORT))
    srv.serve_forever()


if __name__ == "__main__":
    main()