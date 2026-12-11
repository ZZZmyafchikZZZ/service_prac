#!/usr/bin/env python3
import json
import os
import signal
import subprocess
import sys
import time
import urllib.request

CONTROLLER_URL = "http://127.0.0.1:8000"


def get_status():
    with urllib.request.urlopen(f"{CONTROLLER_URL}/status", timeout=2.0) as resp:
        return json.loads(resp.read().decode("utf-8"))


def set_scale(replicas):
    data = json.dumps({"replicas": replicas}).encode("utf-8")
    req = urllib.request.Request(
        f"{CONTROLLER_URL}/scale",
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=2.0) as resp:
        return json.loads(resp.read().decode("utf-8"))


def print_step(title, status_data):
    print(f"
{'='*60}
{title}
{'='*60}")
    print(f"Cluster Status: {status_data['cluster_status']} | Desired: {status_data['desired_replicas']} | Running: {status_data['actual_running_replicas']}")
    print("Nodes:")
    for nid, n in status_data["nodes"].items():
        print(f"  - {nid} ({n['address']}): {n['status']} | replicas={n['replicas_count']}")
    print("Replicas:")
    for r in status_data["replicas"]:
        print(f"  - {r['replica_id']} on {r['node_id']} ({r['endpoint']}): {r['status']} | uptime={r['uptime_seconds']}s")
    if status_data.get("recent_events_history"):
        last_evt = status_data["recent_events_history"][-1]
        print(f"Last Event: {last_evt['replica_id']} -> {last_evt['status']} ({last_evt['reason']})")


def main():
    procs = []
    try:
        # 1. Запуск контроллера и двух агентов
        ctrl = subprocess.Popen([sys.executable, "controller/main.py", "--port", "8000"])
        procs.append(ctrl)
        time.sleep(1.0)

        agent1 = subprocess.Popen([sys.executable, "agent/main.py", "--node-id", "node-1", "--port", "8001"])
        agent2 = subprocess.Popen([sys.executable, "agent/main.py", "--node-id", "node-2", "--port", "8002"])
        procs.extend([agent1, agent2])
        time.sleep(2.5)

        st = get_status()
        print_step("КЕЙС 1: Штатный старт кластера (default_replicas=2)", st)
        assert st["actual_running_replicas"] == 2

        # 2. Увеличение количества реплик (Scale Up)
        set_scale(4)
        time.sleep(2.5)
        st = get_status()
        print_step("КЕЙС 2: Увеличение количества реплик до 4 (Scale Up)", st)
        assert st["actual_running_replicas"] == 4

        # 3. Уменьшение количества реплик (Scale Down)
        set_scale(2)
        time.sleep(2.5)
        st = get_status()
        print_step("КЕЙС 3: Уменьшение количества реплик до 2 (Scale Down)", st)
        assert st["actual_running_replicas"] == 2

        # 4. Остановка одной реплики СПП (Self-healing)
        victim_replica = st["replicas"][0]
        victim_port = int(victim_replica["endpoint"].split(":")[1])
        # Находим PID процесса СПП по порту через lsof/ps или убиваем через pkill по аргументу
        subprocess.run(["pkill", "-9", "-f", f"workload/main.py --port {victim_port}"], check=False)
        time.sleep(3.0)
        st = get_status()
        print_step(f"КЕЙС 5: Аварийная остановка СПП ({victim_replica['replica_id']}) и автовосстановление", st)
        assert st["actual_running_replicas"] == 2

        # 5. Остановка хоста с СА (Node Failure)
        agent2.terminate()
        agent2.wait()
        time.sleep(5.0)
        st = get_status()
        print_step("КЕЙС 4: Остановка хоста node-2 и миграция реплик на node-1", st)
        assert st["nodes"]["node-2"]["status"] == "OFFLINE"
        assert st["actual_running_replicas"] == 2

        # 6. Ввод дополнительного хоста node-3 и увеличение реплик
        agent3 = subprocess.Popen([sys.executable, "agent/main.py", "--node-id", "node-3", "--port", "8003"])
        procs.append(agent3)
        time.sleep(1.5)
        set_scale(4)
        time.sleep(2.5)
        st = get_status()
        print_step("КЕЙС 6: Ввод ноды node-3 и распределение реплик при Scale Up до 4", st)
        assert st["nodes"]["node-3"]["replicas_count"] >= 1
        assert st["actual_running_replicas"] == 4

        # Проверка проксирования бизнес-запроса
        with urllib.request.urlopen(f"{CONTROLLER_URL}/proxy/work", timeout=2.0) as resp:
            proxy_res = json.loads(resp.read().decode("utf-8"))
        print(f"
Проверка проксирования GET /proxy/work: {proxy_res}")

        print("
✅ ВСЕ СЦЕНАРИИ УСПЕШНО ОТРАБОТАНЫ!")

    finally:
        for p in procs:
            if p.poll() is None:
                p.terminate()
                try:
                    p.wait(timeout=2.0)
                except subprocess.TimeoutExpired:
                    p.kill()
        subprocess.run(["pkill", "-9", "-f", "workload/main.py"], check=False)


if __name__ == "__main__":
    main()
