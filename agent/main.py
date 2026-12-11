#!/usr/bin/env python3
import argparse
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

LOCK = threading.Lock()
REPLICAS = {}  # replica_id -> dict(process, port, pid, started_at, status)
NODE_ID = ""
AGENT_HOST = "127.0.0.1"
AGENT_PORT = 8001
CONTROLLER_URL = "http://127.0.0.1:8000"
RUNNING = True


def find_free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def http_post_json(url, payload, timeout=2.0):
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url, data=data, headers={"Content-Type": "application/json"}, method="POST"
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except Exception as e:
        return 0, {"error": str(e)}


def monitor_processes_and_heartbeat():
    while RUNNING:
        report = []
        with LOCK:
            for rep_id, info in list(REPLICAS.items()):
                proc = info["process"]
                ret = proc.poll()
                if ret is not None and info["status"] == "RUNNING":
                    info["status"] = "FAILED"
                    info["exit_code"] = ret
                report.append(
                    {
                        "replica_id": rep_id,
                        "pid": info["pid"],
                        "port": info["port"],
                        "status": info["status"],
                        "started_at": info["started_at"],
                    }
                )

        http_post_json(
            f"{CONTROLLER_URL}/nodes/heartbeat",
            {
                "node_id": NODE_ID,
                "address": f"{AGENT_HOST}:{AGENT_PORT}",
                "replicas": report,
            },
        )
        time.sleep(1.0)


class AgentHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def _send_json(self, code, payload):
        body = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self):
        length = int(self.headers.get("Content-Length", 0))
        if length == 0:
            return {}
        return json.loads(self.rfile.read(length).decode("utf-8"))

    def do_GET(self):
        if self.path == "/health":
            self._send_json(200, {"status": "ONLINE", "node_id": NODE_ID})
        else:
            self._send_json(404, {"error": "Not found"})

    def do_POST(self):
        if self.path == "/replicas/start":
            body = self._read_json()
            replica_id = body.get("replica_id")
            config = body.get("config", {})

            if not replica_id or not config:
                self._send_json(400, {"error": "replica_id and config required"})
                return

            port = find_free_port()
            executable = config.get("executable", sys.executable)
            entrypoint = config.get("entrypoint", "workload/main.py")

            # Конфигурация передается исключительно в оперативную память процесса через ENV
            env = os.environ.copy()
            for k, v in config.get("env", {}).items():
                env[str(k)] = str(v)
            env["PORT"] = str(port)
            env["REPLICA_ID"] = str(replica_id)
            env["NODE_ID"] = NODE_ID

            try:
                proc = subprocess.Popen(
                    [executable, entrypoint, "--port", str(port)],
                    env=env,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
            except Exception as exc:
                self._send_json(500, {"error": f"Failed to spawn process: {exc}"})
                return

            started_at = datetime.now(timezone.utc).isoformat()
            with LOCK:
                REPLICAS[replica_id] = {
                    "process": proc,
                    "pid": proc.pid,
                    "port": port,
                    "started_at": started_at,
                    "status": "RUNNING",
                }

            self._send_json(
                200,
                {
                    "replica_id": replica_id,
                    "node_id": NODE_ID,
                    "endpoint": f"{AGENT_HOST}:{port}",
                    "pid": proc.pid,
                    "status": "RUNNING",
                    "started_at": started_at,
                },
            )

        elif self.path == "/replicas/stop":
            body = self._read_json()
            replica_id = body.get("replica_id")
            with LOCK:
                info = REPLICAS.get(replica_id)
                if not info:
                    self._send_json(404, {"error": "Replica not found"})
                    return
                proc = info["process"]
                info["status"] = "STOPPED"

            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=2.0)
                except subprocess.TimeoutExpired:
                    proc.kill()

            with LOCK:
                REPLICAS.pop(replica_id, None)

            self._send_json(200, {"replica_id": replica_id, "status": "STOPPED"})
        else:
            self._send_json(404, {"error": "Not found"})


def shutdown_agent(signum, frame):
    global RUNNING
    RUNNING = False
    with LOCK:
        for info in REPLICAS.values():
            if info["process"].poll() is None:
                info["process"].terminate()
    sys.exit(0)


signal.signal(signal.SIGTERM, shutdown_agent)
signal.signal(signal.SIGINT, shutdown_agent)


def main():
    global NODE_ID, AGENT_PORT, CONTROLLER_URL
    parser = argparse.ArgumentParser(description="Node Agent (СА)")
    parser.add_argument("--node-id", required=True, help="Unique node identifier")
    parser.add_argument("--port", type=int, default=8001, help="Agent HTTP port")
    parser.add_argument(
        "--controller", default="http://127.0.0.1:8000", help="Controller URL"
    )
    args = parser.parse_args()

    NODE_ID = args.node_id
    AGENT_PORT = args.port
    CONTROLLER_URL = args.controller.rstrip("/")

    # Регистрация агента на контроллере
    for _ in range(10):
        status, _ = http_post_json(
            f"{CONTROLLER_URL}/nodes/register",
            {"node_id": NODE_ID, "address": f"{AGENT_HOST}:{AGENT_PORT}"},
        )
        if status == 200:
            break
        time.sleep(0.5)

    t = threading.Thread(target=monitor_processes_and_heartbeat, daemon=True)
    t.start()

    server = ThreadingHTTPServer((AGENT_HOST, AGENT_PORT), AgentHandler)
    print(f"[Agent {NODE_ID}] Listening on {AGENT_HOST}:{AGENT_PORT}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        shutdown_agent(None, None)


if __name__ == "__main__":
    main()
