#!/usr/bin/env python3
import argparse
import json
import os
import signal
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

START_TIME = time.time()
RUNNING = True
REQUEST_COUNT = 0


def handle_sigterm(signum, frame):
    global RUNNING
    RUNNING = False
    sys.exit(0)


signal.signal(signal.SIGTERM, handle_sigterm)
signal.signal(signal.SIGINT, handle_sigterm)


class WorkloadHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def _send_json(self, code, payload):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        global REQUEST_COUNT
        replica_id = os.environ.get("REPLICA_ID", "unknown")
        node_id = os.environ.get("NODE_ID", "unknown")
        base_load = float(os.environ.get("SIMULATED_LOAD", "25.0"))

        if self.path == "/health":
            uptime = round(time.time() - START_TIME, 2)
            # Эмуляция роста CPU при увеличении запросов
            simulated_cpu = min(99.0, base_load + (REQUEST_COUNT % 10) * 2.0)
            self._send_json(
                200,
                {
                    "status": "OK",
                    "replica_id": replica_id,
                    "node_id": node_id,
                    "uptime_seconds": uptime,
                    "cpu_usage": simulated_cpu,
                    "requests_processed": REQUEST_COUNT,
                },
            )
        elif self.path.startswith("/work"):
            REQUEST_COUNT += 1
            time.sleep(0.02)
            self._send_json(
                200,
                {
                    "message": "Workload executed successfully",
                    "replica_id": replica_id,
                    "node_id": node_id,
                    "app_env": os.environ.get("APP_ENV", "default"),
                    "request_number": REQUEST_COUNT,
                },
            )
        else:
            self._send_json(404, {"error": "Not found"})


def main():
    parser = argparse.ArgumentParser(description="Workload Service (СПП)")
    parser.add_argument("--port", type=int, default=int(os.environ.get("PORT", 9000)))
    args = parser.parse_args()

    server = ThreadingHTTPServer(("127.0.0.1", args.port), WorkloadHandler)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
