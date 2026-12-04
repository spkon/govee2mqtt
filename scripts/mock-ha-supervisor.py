"""Minimal read-only Supervisor fixture for the isolated container smoke test."""

import json
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path


class Supervisor(BaseHTTPRequestHandler):
    def do_GET(self):
        options = json.loads(Path(sys.argv[1]).read_text())
        if self.path == "/addons/self/info":
            data = {"options": options, "slug": "isolated_test", "name": "Isolated test"}
        elif self.path == "/addons/self/options":
            data = options
        elif self.path == "/services/mqtt":
            data = {"host": options["mqtt_host"], "port": options["mqtt_port"], "username": "", "password": ""}
        else:
            self.send_error(404)
            return
        body = json.dumps({"result": "ok", "data": data}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    HTTPServer(("0.0.0.0", 80), Supervisor).serve_forever()
