#!/usr/bin/env python3
import argparse
import json
import signal
import sys
import threading
import time
import urllib.request
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

LOCK = threading.Lock()
S3_CONFIG_PATH = "s3_mock/spp_config.json"
NODE_TIMEOUT_SEC = 3.5
RUNNING = True

# Состояние кластера (КСК)
STATE = {
    "desired_replicas": 2,
    "nodes": {},  # node_id -> {address, status, last_heartbeat}
    "replicas": {},  # replica_id -> {replica_id, node_id, endpoint, status, started_at, cpu_usage}
    "history": [],  # Список завершенных/упавших реплик для аудита в /status
    "rr_index": 0,
}


def load_s3_config():
    with open(S3_CONFIG_PATH, "r", encoding="utf-8") as f:
        return json.load(f)


def http_json(url, method="GET", payload=None, timeout=1.5):
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if payload is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
    except Exception as e:
        return 0, {"error": str(e)}


def record_history(replica_info, reason):
    entry = dict(replica_info)
    entry["terminated_at"] = datetime.now(timezone.utc).isoformat()
    entry["reason"] = reason
    STATE["history"].append(entry)
    if len(STATE["history"]) > 20:
        STATE["history"] = STATE["history"][-20:]


def reconcile_loop():
    while RUNNING:
        time.sleep(0.8)
        now = time.time()
        try:
            s3_cfg = load_s3_config()
        except Exception:
            continue

        to_start = []
        to_stop = []

        with LOCK:
            # 1. Проверка таймаутов нод (Heartbeat)
            for node_id, node in STATE["nodes"].items():
                if node["status"] == "ONLINE" and (now - node["last_heartbeat_ts"] > NODE_TIMEOUT_SEC):
                    node["status"] = "OFFLINE"
                    # Помечаем все реплики на упавшей ноде как LOST
                    for rep_id, rep in list(STATE["replicas"].items()):
                        if rep["node_id"] == node_id:
                            rep["status"] = "LOST_NODE_OFFLINE"
                            record_history(rep, "Node went OFFLINE")
                            del STATE["replicas"][rep_id]

            online_nodes = [
                (nid, n) for nid, n in STATE["nodes"].items() if n["status"] == "ONLINE"
            ]
            if not online_nodes:
                continue

            # Подсчет живых и запускающихся реплик
            active_replicas = [
                r
                for r in STATE["replicas"].values()
                if r["status"] in ("RUNNING", "STARTING")
            ]
            desired = STATE["desired_replicas"]

            # 2. Балансировка и планирование запуска (Least Loaded)
            if len(active_replicas) < desired:
                deficit = desired - len(active_replicas)
                # Считаем текущее кол-во реплик на каждой ONLINE ноде
                node_counts = {nid: 0 for nid, _ in online_nodes}
                for r in active_replicas:
                    if r["node_id"] in node_counts:
                        node_counts[r["node_id"]] += 1

                for _ in range(deficit):
                    target_node_id = min(node_counts, key=node_counts.get)
                    node_counts[target_node_id] += 1
                    rep_id = f"spp-{uuid.uuid4().hex[:8]}"
                    STATE["replicas"][rep_id] = {
                        "replica_id": rep_id,
                        "node_id": target_node_id,
                        "endpoint": None,
                        "status": "STARTING",
                        "started_at": datetime.now(timezone.utc).isoformat(),
                        "cpu_usage": 0.0,
                    }
                    to_start.append(
                        (STATE["nodes"][target_node_id]["address"], rep_id, s3_cfg)
                    )

            # 3. Уменьшение количества реплик (Scale Down) — убираем с самых нагруженных нод
            elif len(active_replicas) > desired:
                excess = len(active_replicas) - desired
                node_replicas = {nid: [] for nid, _ in online_nodes}
                for r in active_replicas:
                    if r["node_id"] in node_replicas:
                        node_replicas[r["node_id"]].append(r)

                for _ in range(excess):
                    busiest_node = max(node_replicas, key=lambda k: len(node_replicas[k]))
                    if not node_replicas[busiest_node]:
                        break
                    victim = node_replicas[busiest_node].pop()
                    victim["status"] = "STOPPING"
                    record_history(victim, "Scale Down")
                    del STATE["replicas"][victim["replica_id"]]
                    to_stop.append(
                        (STATE["nodes"][busiest_node]["address"], victim["replica_id"])
                    )

        # Выполняем сетевые вызовы к агентам вне блокировки
        for agent_addr, rep_id, cfg in to_start:
            status, resp = http_json(
                f"http://{agent_addr}/replicas/start",
                method="POST",
                payload={"replica_id": rep_id, "config": cfg},
            )
            with LOCK:
                if rep_id in STATE["replicas"]:
                    if status == 200:
                        STATE["replicas"][rep_id]["status"] = "RUNNING"
                        STATE["replicas"][rep_id]["endpoint"] = resp.get("endpoint")
                        STATE["replicas"][rep_id]["started_at"] = resp.get(
                            "started_at", STATE["replicas"][rep_id]["started_at"]
                        )
                    else:
                        failed_rep = STATE["replicas"].pop(rep_id)
                        failed_rep["status"] = "START_FAILED"
                        record_history(failed_rep, f"Agent start failed: {resp}")

        for agent_addr, rep_id in to_stop:
            http_json(
                f"http://{agent_addr}/replicas/stop",
                method="POST",
                payload={"replica_id": rep_id},
            )


def health_and_autoscale_loop():
    while RUNNING:
        time.sleep(1.5)
        with LOCK:
            running_reps = [
                dict(r)
                for r in STATE["replicas"].values()
                if r["status"] == "RUNNING" and r.get("endpoint")
            ]

        if not running_reps:
            continue

        cpu_samples = []
        for rep in running_reps:
            status, resp = http_json(f"http://{rep['endpoint']}/health", timeout=1.0)
            with LOCK:
                current = STATE["replicas"].get(rep["replica_id"])
                if not current:
                    continue
                if status == 200:
                    cpu = float(resp.get("cpu_usage", 0.0))
                    current["cpu_usage"] = cpu
                    cpu_samples.append(cpu)
                else:
                    current["status"] = "FAILED_HEALTHCHECK"
                    record_history(current, "Healthcheck failed / process died")
                    del STATE["replicas"][rep["replica_id"]]

        # Автомасштабирование по нагрузке (HPA)
        try:
            s3_cfg = load_s3_config()
            auto = s3_cfg.get("autoscale", {})
            if auto.get("enabled") and cpu_samples:
                avg_cpu = sum(cpu_samples) / len(cpu_samples)
                with LOCK:
                    cur_desired = STATE["desired_replicas"]
                    if avg_cpu > auto.get("cpu_threshold_up", 80.0) and cur_desired < s3_cfg.get("max_replicas", 10):
                        STATE["desired_replicas"] = cur_desired + 1
                    elif avg_cpu < auto.get("cpu_threshold_down", 15.0) and cur_desired > s3_cfg.get("min_replicas", 1):
                        STATE["desired_replicas"] = cur_desired - 1
        except Exception:
            pass


def build_status_snapshot():
    now_dt = datetime.now(timezone.utc)
    with LOCK:
        nodes_view = {}
        for nid, n in STATE["nodes"].items():
            rep_count = sum(
                1
                for r in STATE["replicas"].values()
                if r["node_id"] == nid and r["status"] in ("RUNNING", "STARTING")
            )
            nodes_view[nid] = {
                "address": n["address"],
                "status": n["status"],
                "last_heartbeat": n["last_heartbeat"],
                "replicas_count": rep_count,
            }

        replicas_view = []
        running_count = 0
        for r in STATE["replicas"].values():
            if r["status"] == "RUNNING":
                running_count += 1
            started_dt = datetime.fromisoformat(r["started_at"])
            uptime = max(0.0, round((now_dt - started_dt).total_seconds(), 2))
            replicas_view.append(
                {
                    "replica_id": r["replica_id"],
                    "node_id": r["node_id"],
                    "endpoint": r["endpoint"],
                    "status": r["status"],
                    "started_at": r["started_at"],
                    "uptime_seconds": uptime,
                    "cpu_usage": r.get("cpu_usage", 0.0),
                }
            )

        desired = STATE["desired_replicas"]
        cluster_status = "HEALTHY" if running_count == desired and desired > 0 else "DEGRADED"

        return {
            "cluster_status": cluster_status,
            "desired_replicas": desired,
            "actual_running_replicas": running_count,
            "nodes": nodes_view,
            "replicas": replicas_view,
            "recent_events_history": STATE["history"][-5:],
        }


class ControllerHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def _send_json(self, code, payload):
        body = json.dumps(payload, indent=2, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self):
        length = int(self.headers.get("Content-Length", 0))
        if length == 0:
            return {}
        return json.loads(self.rfile.read(length).decode("utf-8"))

    def do_GET(self):
        if self.path == "/status":
            self._send_json(200, build_status_snapshot())

        elif self.path.startswith("/proxy/"):
            # Балансировщик нагрузки (Round Robin)
            with LOCK:
                healthy = [
                    r
                    for r in STATE["replicas"].values()
                    if r["status"] == "RUNNING" and r.get("endpoint")
                ]
                if not healthy:
                    self._send_json(503, {"error": "No healthy workload replicas available"})
                    return
                idx = STATE["rr_index"] % len(healthy)
                STATE["rr_index"] += 1
                target = healthy[idx]

            subpath = self.path[len("/proxy") :]
            status, resp = http_json(f"http://{target['endpoint']}{subpath}", timeout=2.0)
            if status == 200:
                resp["proxied_by"] = "service-controller"
                self._send_json(200, resp)
            else:
                self._send_json(502, {"error": "Upstream replica error", "details": resp})
        else:
            self._send_json(404, {"error": "Unknown endpoint"})

    def do_POST(self):
        if self.path == "/scale":
            body = self._read_json()
            replicas = body.get("replicas")
            if not isinstance(replicas, int) or replicas < 0:
                self._send_json(400, {"error": "replicas must be a non-negative integer"})
                return
            with LOCK:
                STATE["desired_replicas"] = replicas
            self._send_json(200, {"message": "Desired replicas updated", "desired_replicas": replicas})

        elif self.path == "/nodes/register":
            body = self._read_json()
            node_id = body.get("node_id")
            address = body.get("address")
            if not node_id or not address:
                self._send_json(400, {"error": "node_id and address required"})
                return
            now_iso = datetime.now(timezone.utc).isoformat()
            with LOCK:
                STATE["nodes"][node_id] = {
                    "address": address,
                    "status": "ONLINE",
                    "last_heartbeat": now_iso,
                    "last_heartbeat_ts": time.time(),
                }
            self._send_json(200, {"message": f"Node {node_id} registered"})

        elif self.path == "/nodes/heartbeat":
            body = self._read_json()
            node_id = body.get("node_id")
            address = body.get("address")
            agent_replicas = body.get("replicas", [])
            now_iso = datetime.now(timezone.utc).isoformat()

            with LOCK:
                if node_id not in STATE["nodes"]:
                    STATE["nodes"][node_id] = {
                        "address": address,
                        "status": "ONLINE",
                        "last_heartbeat": now_iso,
                        "last_heartbeat_ts": time.time(),
                    }
                else:
                    STATE["nodes"][node_id]["status"] = "ONLINE"
                    STATE["nodes"][node_id]["last_heartbeat"] = now_iso
                    STATE["nodes"][node_id]["last_heartbeat_ts"] = time.time()

                # Синхронизация статусов реплик, о которых сообщил агент
                for arep in agent_replicas:
                    rid = arep["replica_id"]
                    if rid in STATE["replicas"] and arep["status"] == "FAILED":
                        failed_rep = STATE["replicas"].pop(rid)
                        failed_rep["status"] = "FAILED"
                        record_history(failed_rep, "Process crashed on node (reported by Agent)")
            self._send_json(200, {"ack": True})
        else:
            self._send_json(404, {"error": "Unknown endpoint"})


def shutdown_controller(signum, frame):
    global RUNNING
    RUNNING = False
    sys.exit(0)


signal.signal(signal.SIGTERM, shutdown_controller)
signal.signal(signal.SIGINT, shutdown_controller)


def main():
    global S3_CONFIG_PATH
    parser = argparse.ArgumentParser(description="Service Controller (СК)")
    parser.add_argument("--port", type=int, default=8000, help="Controller HTTP port")
    parser.add_argument("--s3-path", default="s3_mock/spp_config.json", help="Path to S3 config")
    args = parser.parse_args()

    S3_CONFIG_PATH = args.s3_path
    cfg = load_s3_config()
    with LOCK:
        STATE["desired_replicas"] = cfg.get("default_replicas", 2)

    threading.Thread(target=reconcile_loop, daemon=True).start()
    threading.Thread(target=health_and_autoscale_loop, daemon=True).start()

    server = ThreadingHTTPServer(("127.0.0.1", args.port), ControllerHandler)
    print(f"[Controller] Running on 127.0.0.1:{args.port} (default_replicas={STATE['desired_replicas']})")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        shutdown_controller(None, None)


if __name__ == "__main__":
    main()
