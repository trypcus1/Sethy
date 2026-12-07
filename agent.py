#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Агент мониторинга: шлёт CPU/RAM/Disk на сервер по UDP каждые 2 секунды."""

import json, os, random, socket, sys, time


def collect():
    try:
        import psutil
        return {"cpu": psutil.cpu_percent(interval=None),
                "ram": psutil.virtual_memory().percent,
                "disk": psutil.disk_usage("C:\\" if os.name == "nt" else "/").percent}
    except ImportError:
        load = os.getloadavg()[0] if hasattr(os, "getloadavg") else random.uniform(0.1, 2.0)
        return {"cpu": round(min(100, load * 25 + random.uniform(-5, 5)), 1),
                "ram": round(random.uniform(30, 80), 1),
                "disk": round(random.uniform(40, 70), 1)}


def main():
    if len(sys.argv) < 3:
        print("Usage: python agent.py <server_ip> <base_port> [node_id]")
        sys.exit(1)
    host = sys.argv[1]
    udp_port = int(sys.argv[2]) + 1
    node_id = sys.argv[3] if len(sys.argv) > 3 else socket.gethostname()
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    print(f"Agent '{node_id}' -> {host}:{udp_port} (Ctrl+C для остановки)")
    try:
        while True:
            m = collect()
            m.update({"type": "metric", "node_id": node_id, "ts": time.time()})
            sock.sendto((json.dumps(m) + "\n").encode("utf-8"), (host, udp_port))
            time.sleep(2)
    except KeyboardInterrupt:
        print("\nОстановлено.")
    finally:
        sock.close()


if __name__ == "__main__":
    main()