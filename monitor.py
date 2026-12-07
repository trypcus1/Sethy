#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Network Node Monitor — распределённая система мониторинга узлов.
Тёмный GUI (Tkinter) + asyncio + TCP/UDP/Multicast/JSON/HTTP/FTP/SMTP.
"""

import asyncio
import json
import os
import queue
import random
import smtplib
import socket
import struct
import threading
import time
import tkinter as tk
from collections import deque
from datetime import datetime
from email.message import EmailMessage
from ftplib import FTP
from tkinter import filedialog, messagebox, ttk
from urllib.request import urlopen

# ------------------------------------------------------------------ настройки
SETTINGS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                             "monitor_settings.json")
DEFAULT_SETTINGS = {
    "http_url": "https://wttr.in/Barnaul?format=3",
    "ftp":  {"host": "", "port": 21,  "user": "", "password": "", "dir": ""},
    "smtp": {"host": "", "port": 587, "user": "", "password": "", "to": ""},
    "alerts": {"cpu": 90, "ram": 90, "disk": 90},
}

MCAST_GROUP = "239.1.1.1"
MCAST_PORT = 50010
METRIC_HISTORY = 60             # точек на графике
AGENT_TIMEOUT = 10              # секунд до объявления узла offline
ALERT_COOLDOWN = 60             # секунд между повторными алертами по одному полю

# ------------------------------------------------------------------- палитра
BG, BG2, BG3 = "#1e1e2e", "#2a2a3e", "#313145"
FG, MUTED = "#cdd6f4", "#6c7086"
ACCENT, OK, WARN, ERR = "#89b4fa", "#a6e3a1", "#f9e2af", "#f38ba8"


def load_settings():
    data = {}
    try:
        with open(SETTINGS_FILE, encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError):
        pass
    base = json.loads(json.dumps(DEFAULT_SETTINGS))
    for k, v in data.items():
        if isinstance(v, dict) and isinstance(base.get(k), dict):
            base[k].update(v)
        else:
            base[k] = v
    return base


def save_settings(s):
    with open(SETTINGS_FILE, "w", encoding="utf-8") as f:
        json.dump(s, f, ensure_ascii=False, indent=2)


def encode(obj):
    return (json.dumps(obj, ensure_ascii=False) + "\n").encode("utf-8")


# --------------------------------------------------------------- фрейминг JSON
class LineReader:
    """Собирает JSON-объекты из TCP-потока (recv не гарантирует целое сообщение)."""

    def __init__(self, reader):
        self.reader = reader
        self.buf = b""

    async def read(self):
        while b"\n" not in self.buf:
            chunk = await self.reader.read(4096)
            if not chunk:
                return None
            self.buf += chunk
        line, self.buf = self.buf.split(b"\n", 1)
        if not line.strip():
            return await self.read()
        try:
            return json.loads(line.decode("utf-8"))
        except ValueError:
            return await self.read()


# ---------------------------------------------------------------- asyncio-цикл
class AsyncRunner:
    """Отдельный поток с asyncio-циклом; GUI шлёт в него корутины."""

    def __init__(self):
        self.loop = asyncio.new_event_loop()
        threading.Thread(target=self._run, daemon=True).start()

    def _run(self):
        asyncio.set_event_loop(self.loop)
        self.loop.run_forever()

    def submit(self, coro):
        return asyncio.run_coroutine_threadsafe(coro, self.loop)


# ============================================================== СЕРВЕР
class MonitorServer:
    """TCP (регистрация + команды), UDP (метрики + ping), Multicast-анонс."""

    def __init__(self, base_port, emit):
        self.base_port = base_port
        self.tcp_port = base_port
        self.udp_port = base_port + 1
        self.emit = emit
        self.viewers = set()                # asyncio writer-объекты
        self.agents = {}                    # node_id -> {"info","metrics","last_seen","writer"}
        self.history = {}                   # node_id -> deque[(ts, cpu, ram, disk)]
        self.alert_last = {}                # (node_id, field) -> ts
        self.running = False
        self.tcp_srv = None
        self.udp_transport = None
        self.tasks = set()

    # ------------------------------------------------------------- запуск
    async def start(self):
        self.running = True
        self.tcp_srv = await asyncio.start_server(
            self._handle_tcp, "0.0.0.0", self.tcp_port)

        class _Udp(asyncio.DatagramProtocol):
            def __init__(self, cb): self.cb = cb
            def datagram_received(self, data, addr): self.cb(data, addr)

        self.udp_transport, _ = await asyncio.get_running_loop().create_datagram_endpoint(
            lambda: _Udp(self._handle_udp), local_addr=("0.0.0.0", self.udp_port))
        self.tasks.add(asyncio.create_task(self._announce_loop()))
        self.tasks.add(asyncio.create_task(self._cleanup_loop()))
        self.emit({"kind": "system",
                   "text": f"Сервер запущен (TCP {self.tcp_port}, UDP {self.udp_port})"})

    async def stop(self):
        self.running = False
        if self.tcp_srv:
            self.tcp_srv.close()
            try: await self.tcp_srv.wait_closed()
            except Exception: pass
            self.tcp_srv = None
        for t in self.tasks: t.cancel()
        self.tasks.clear()
        for w in list(self.viewers):
            try: w.close()
            except Exception: pass
        self.viewers.clear()
        self.agents.clear()
        self.history.clear()
        self.emit({"kind": "system", "text": "Сервер остановлен"})
        self.emit({"kind": "nodes", "nodes": []})

    # ------------------------------------------------------------- TCP
    async def _handle_tcp(self, reader, writer):
        lr = LineReader(reader)
        role, node_id = None, None
        try:
            while True:
                msg = await lr.read()
                if msg is None:
                    break
                t = msg.get("type")
                if role is None:
                    if t == "hello_agent":
                        role = "agent"
                        node_id = str(msg.get("node_id") or "unknown")
                        self.agents[node_id] = {
                            "info": msg, "metrics": {"cpu": 0, "ram": 0, "disk": 0},
                            "last_seen": time.time(), "writer": writer}
                        self.history.setdefault(node_id, deque(maxlen=METRIC_HISTORY))
                        self._to_viewers({"type": "node_joined", "node_id": node_id,
                                          "info": msg})
                    elif t == "hello_viewer":
                        role = "viewer"
                        self.viewers.add(writer)
                        snap = {"type": "snapshot",
                                "nodes": [{"node_id": nid, "info": a["info"],
                                           "metrics": a["metrics"]}
                                          for nid, a in self.agents.items()]}
                        writer.write(encode(snap))
                        await writer.drain()
                    else:
                        break
                elif role == "agent" and t == "result":
                    self._to_viewers(msg)
                elif role == "viewer" and t == "command":
                    target = msg.get("node_id")
                    ag = self.agents.get(target)
                    if ag and ag.get("writer"):
                        try:
                            ag["writer"].write(encode({"type": "command",
                                                       "cmd": msg.get("cmd")}))
                            await ag["writer"].drain()
                        except Exception:
                            pass
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            if role == "viewer":
                self.viewers.discard(writer)
            elif role == "agent" and node_id:
                self.agents.pop(node_id, None)
                self._to_viewers({"type": "node_left", "node_id": node_id})
            try:
                writer.close()
            except Exception:
                pass

    # ------------------------------------------------------------- UDP
    def _handle_udp(self, data, addr):
        try:
            msg = json.loads(data.decode("utf-8").strip())
        except (ValueError, UnicodeDecodeError):
            return
        t = msg.get("type")
        if t == "ping":
            try:
                self.udp_transport.sendto(b"pong", addr)
            except Exception:
                pass
            return
        if t != "metric":
            return
        node_id = msg.get("node_id")
        if not node_id or node_id not in self.agents:
            return
        ag = self.agents[node_id]
        ag["last_seen"] = time.time()
        ag["metrics"] = {k: float(msg.get(k, 0)) for k in ("cpu", "ram", "disk")}
        self.history[node_id].append((time.time(), ag["metrics"]["cpu"],
                                      ag["metrics"]["ram"], ag["metrics"]["disk"]))
        self._to_viewers({"type": "metric", "node_id": node_id,
                          **ag["metrics"], "ts": time.time()})
        self._check_alerts(node_id, ag["metrics"])

    def _to_viewers(self, obj):
        data = encode(obj)
        for w in list(self.viewers):
            try:
                w.write(data)
            except Exception:
                self.viewers.discard(w)

    # ------------------------------------------------------------- Multicast
    async def _announce_loop(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 1)
        payload = f"MONITOR_SERVER|{self._local_ip()}|{self.base_port}".encode("utf-8")
        try:
            while self.running:
                try:
                    sock.sendto(payload, (MCAST_GROUP, MCAST_PORT))
                except OSError:
                    pass
                await asyncio.sleep(3)
        finally:
            sock.close()

    @staticmethod
    def _local_ip():
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            s.connect(("8.8.8.8", 80)); return s.getsockname()[0]
        except OSError:
            return "127.0.0.1"
        finally:
            s.close()

    # ------------------------------------------------------------- алерты
    async def _cleanup_loop(self):
        while self.running:
            await asyncio.sleep(3)
            now = time.time()
            for nid, ag in list(self.agents.items()):
                if now - ag["last_seen"] > AGENT_TIMEOUT:
                    self.agents.pop(nid, None)
                    self._to_viewers({"type": "node_left", "node_id": nid})

    def _check_alerts(self, node_id, metrics):
        cfg = load_settings()["alerts"]
        now = time.time()
        for field, threshold in cfg.items():
            value = metrics.get(field, 0)
            if value < threshold:
                continue
            key = (node_id, field)
            if now - self.alert_last.get(key, 0) < ALERT_COOLDOWN:
                continue
            self.alert_last[key] = now
            text = f"ALERT: {node_id} — {field.upper()} {value:.0f}% >= {threshold}%"
            self._to_viewers({"type": "alert", "text": text})
            threading.Thread(target=self._send_alert_email,
                             args=(text,), daemon=True).start()

    def _send_alert_email(self, text):
        cfg = load_settings()["smtp"]
        if not cfg.get("host") or not cfg.get("to"):
            return
        msg = EmailMessage()
        msg["Subject"] = "Monitor ALERT"
        msg["From"] = cfg.get("user") or "monitor@localhost"
        msg["To"] = cfg["to"]
        msg.set_content(text)
        try:
            port = int(cfg.get("port") or 587)
            if port == 465:
                s = smtplib.SMTP_SSL(cfg["host"], port, timeout=10)
            else:
                s = smtplib.SMTP(cfg["host"], port, timeout=10)
                s.starttls()
            if cfg.get("user"):
                s.login(cfg["user"], cfg.get("password", ""))
            s.send_message(msg); s.quit()
        except Exception:
            pass


# ============================================================== КЛИЕНТ
class MonitorClient:
    """Дашборд-клиент: подключается к серверу, получает метрики и алерты."""

    def __init__(self, host, port, emit):
        self.host, self.port, self.emit = host, port, emit
        self.reader = self.writer = None
        self.connected = False

    async def connect(self):
        self.reader, self.writer = await asyncio.open_connection(self.host, self.port)
        self.writer.write(encode({"type": "hello_viewer"}))
        await self.writer.drain()
        self.connected = True
        self.emit({"kind": "status", "connected": True,
                   "text": f"Подключено к {self.host}:{self.port}"})
        asyncio.create_task(self._reader_loop())

    async def _reader_loop(self):
        lr = LineReader(self.reader)
        try:
            while True:
                msg = await lr.read()
                if msg is None:
                    break
                msg["kind"] = msg.get("type", "msg")
                self.emit(msg)
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            self.connected = False
            self.emit({"kind": "status", "connected": False,
                       "text": "Соединение потеряно"})

    async def send_command(self, node_id, cmd):
        if not self.connected:
            return
        self.writer.write(encode({"type": "command", "node_id": node_id, "cmd": cmd}))
        await self.writer.drain()

    async def disconnect(self):
        self.connected = False
        if self.writer:
            try:
                self.writer.close(); await self.writer.wait_closed()
            except Exception:
                pass


# ============================================================== GUI
class MonitorApp:
    def __init__(self, root):
        self.root = root
        root.title("Network Node Monitor")
        root.geometry("1180x720")
        root.configure(bg=BG)

        self.runner = AsyncRunner()
        self.events = queue.Queue()
        self.server = None
        self.client = None
        self.nodes = {}                 # node_id -> {"info","metrics","online"}
        self.selected = None
        self.chart_hist = deque(maxlen=METRIC_HISTORY)
        self.discovered = {}
        self.log_lines = []

        self._build_ui()
        threading.Thread(target=self._mcast_loop, daemon=True).start()
        self.root.after(100, self._poll_events)
        self.root.after(500, self._redraw_chart)
        self.root.protocol("WM_DELETE_WINDOW", self.on_close)

    # --------------------------------------------------------------- UI
    def _build_ui(self):
        style = ttk.Style()
        style.theme_use("clam")
        style.configure("TFrame", background=BG)
        style.configure("Panel.TFrame", background=BG2)
        style.configure("TLabel", background=BG, foreground=FG, font=("TkDefaultFont", 10))
        style.configure("Header.TLabel", background=BG2, foreground=FG,
                        font=("TkDefaultFont", 10, "bold"))
        style.configure("CardValue.TLabel", background=BG2, foreground=ACCENT,
                        font=("TkDefaultFont", 26, "bold"))
        style.configure("CardLabel.TLabel", background=BG2, foreground=MUTED,
                        font=("TkDefaultFont", 9))
        style.configure("TButton", background=BG3, foreground=FG, borderwidth=0,
                        focusthickness=0, padding=6)
        style.map("TButton", background=[("active", ACCENT)], foreground=[("active", BG)])
        style.configure("TEntry", fieldbackground=BG3, foreground=FG, insertcolor=FG,
                        borderwidth=0)
        style.configure("Treeview", background=BG2, fieldbackground=BG2, foreground=FG,
                        borderwidth=0, rowheight=24)
        style.configure("Treeview.Heading", background=BG3, foreground=FG,
                        borderwidth=0, font=("TkDefaultFont", 9, "bold"))
        style.map("Treeview", background=[("selected", ACCENT)],
                  foreground=[("selected", BG)])

        # --- верхняя панель
        top = tk.Frame(self.root, bg=BG2, height=54)
        top.pack(fill="x")
        top.pack_propagate(False)
        tk.Label(top, text="⬢ Node Monitor", bg=BG2, fg=ACCENT,
                 font=("TkDefaultFont", 14, "bold")).pack(side="left", padx=14)

        self.port_var = tk.StringVar(value="6000")
        self.host_var = tk.StringVar(value="127.0.0.1")
        for lbl, var, w in (("Порт:", self.port_var, 6),
                            ("IP:", self.host_var, 14)):
            tk.Label(top, text=lbl, bg=BG2, fg=MUTED).pack(side="left", padx=(10, 2))
            ttk.Entry(top, textvariable=var, width=w).pack(side="left")

        self.btn_srv_start = ttk.Button(top, text="Запустить сервер",
                                        command=self.start_server)
        self.btn_srv_start.pack(side="left", padx=(12, 4))
        self.btn_srv_stop = ttk.Button(top, text="Стоп", command=self.stop_server,
                                       state="disabled")
        self.btn_srv_stop.pack(side="left")
        self.btn_connect = ttk.Button(top, text="Подключиться", command=self.connect)
        self.btn_connect.pack(side="left", padx=(12, 4))
        self.btn_disconnect = ttk.Button(top, text="Отключиться",
                                         command=self.disconnect, state="disabled")
        self.btn_disconnect.pack(side="left")

        self.status_dot = tk.Label(top, text="●", bg=BG2, fg=ERR,
                                   font=("TkDefaultFont", 14))
        self.status_dot.pack(side="right", padx=(4, 12))
        self.status_lbl = tk.Label(top, text="Не подключено", bg=BG2, fg=MUTED)
        self.status_lbl.pack(side="right")

        # --- основная область
        body = tk.Frame(self.root, bg=BG)
        body.pack(fill="both", expand=True, padx=8, pady=8)

        # левая панель — узлы
        left = tk.Frame(body, bg=BG2)
        left.pack(side="left", fill="y", padx=(0, 8))
        tk.Label(left, text="УЗЛЫ", bg=BG2, fg=MUTED,
                 font=("TkDefaultFont", 9, "bold")).pack(anchor="w", padx=10, pady=(10, 4))
        cols = ("node", "cpu", "ram", "disk")
        self.tree = ttk.Treeview(left, columns=cols, show="headings", height=20)
        for c, t, w in zip(cols, ("Узел", "CPU%", "RAM%", "DISK%"),
                           (120, 50, 50, 55)):
            self.tree.heading(c, text=t)
            self.tree.column(c, width=w, anchor="center")
        self.tree.pack(fill="both", expand=True, padx=6, pady=(0, 6))
        self.tree.bind("<<TreeviewSelect>>", self._on_select)
        self.tree.tag_configure("offline", foreground=MUTED)

        # центральная панель — карточки + график
        center = tk.Frame(body, bg=BG)
        center.pack(side="left", fill="both", expand=True)

        cards = tk.Frame(center, bg=BG)
        cards.pack(fill="x", pady=(0, 8))
        self.cpu_val, self.ram_val, self.disk_val = self._card(cards, "CPU", ACCENT)
        self.cpu_val.master.pack(side="left", padx=(0, 8), expand=True, fill="x")
        self.ram_val.master.pack(side="left", padx=(0, 8), expand=True, fill="x")
        self.disk_val.master.pack(side="left", expand=True, fill="x")

        chart_frame = tk.Frame(center, bg=BG2)
        chart_frame.pack(fill="both", expand=True)
        tk.Label(chart_frame, text="ИСТОРИЯ МЕТРИК", bg=BG2, fg=MUTED,
                 font=("TkDefaultFont", 9, "bold")).pack(anchor="w", padx=10, pady=(8, 2))
        self.chart = tk.Canvas(chart_frame, bg=BG2, highlightthickness=0, height=260)
        self.chart.pack(fill="both", expand=True, padx=8, pady=8)

        legend = tk.Frame(chart_frame, bg=BG2)
        legend.pack(fill="x", padx=10, pady=(0, 8))
        for text, color in (("CPU", ACCENT), ("RAM", WARN), ("DISK", ERR)):
            tk.Label(legend, text="■", bg=BG2, fg=color).pack(side="left", padx=(0, 4))
            tk.Label(legend, text=text, bg=BG2, fg=MUTED).pack(side="left", padx=(0, 14))

        # правая панель — лог + команды
        right = tk.Frame(body, bg=BG2, width=320)
        right.pack(side="left", fill="y", padx=(8, 0))
        right.pack_propagate(False)
        tk.Label(right, text="ЖУРНАЛ", bg=BG2, fg=MUTED,
                 font=("TkDefaultFont", 9, "bold")).pack(anchor="w", padx=10, pady=(10, 4))
        self.log = tk.Text(right, bg=BG3, fg=FG, bd=0, height=18, wrap="word",
                           insertbackground=FG, font=("TkFixedFont", 9))
        self.log.pack(fill="both", expand=True, padx=8)
        self.log.tag_config("sys", foreground=MUTED)
        self.log.tag_config("ok", foreground=OK)
        self.log.tag_config("warn", foreground=WARN)
        self.log.tag_config("err", foreground=ERR)
        self.log.tag_config("info", foreground=ACCENT)
        self.log.config(state="disabled")

        cmd = tk.Frame(right, bg=BG2)
        cmd.pack(fill="x", padx=8, pady=8)
        self.cmd_entry = ttk.Entry(cmd)
        self.cmd_entry.pack(fill="x")
        self.cmd_entry.bind("<Return>", self.send_command)
        tk.Label(cmd, text="/ping /bot /logs /save /help",
                 bg=BG2, fg=MUTED, font=("TkDefaultFont", 8)
                 ).pack(anchor="w", pady=(4, 0))

        # --- нижняя панель
        bottom = tk.Frame(self.root, bg=BG2, height=28)
        bottom.pack(fill="x", side="bottom")
        bottom.pack_propagate(False)
        self.found_lbl = tk.Label(bottom, text="Найдено серверов: 0",
                                  bg=BG2, fg=MUTED, font=("TkDefaultFont", 9))
        self.found_lbl.pack(side="left", padx=12)
        ttk.Button(bottom, text="Настройки", command=self.open_settings
                   ).pack(side="right", padx=8, pady=2)

    def _card(self, parent, title, color):
        f = tk.Frame(parent, bg=BG2)
        tk.Label(f, text=title, bg=BG2, fg=MUTED,
                 font=("TkDefaultFont", 9, "bold")).pack(anchor="w", padx=14, pady=(10, 0))
        val = tk.Label(f, text="—", bg=BG2, fg=color,
                       font=("TkDefaultFont", 26, "bold"))
        val.pack(anchor="w", padx=14, pady=(0, 10))
        return val, val, val

    # --------------------------------------------------------------- события
    def _poll_events(self):
        try:
            while True:
                self._handle_event(self.events.get_nowait())
        except queue.Empty:
            pass
        self.root.after(100, self._poll_events)

    def _handle_event(self, ev):
        k = ev.get("kind")
        if k == "system":
            self._log(ev.get("text", ""), "sys")
        elif k == "alert":
            self._log(ev.get("text", ""), "err")
        elif k == "status":
            self._set_status(bool(ev.get("connected")), ev.get("text", ""))
        elif k == "snapshot":
            self.nodes.clear()
            for n in ev.get("nodes", []):
                self.nodes[n["node_id"]] = {"info": n["info"], "metrics": n["metrics"],
                                            "online": True}
            self._refresh_tree()
        elif k == "node_joined":
            self.nodes[ev["node_id"]] = {"info": ev.get("info", {}),
                                         "metrics": {"cpu": 0, "ram": 0, "disk": 0},
                                         "online": True}
            self._refresh_tree()
            self._log(f"Узел онлайн: {ev['node_id']}", "ok")
        elif k == "node_left":
            if ev["node_id"] in self.nodes:
                self.nodes[ev["node_id"]]["online"] = False
            self._refresh_tree()
            self._log(f"Узел offline: {ev['node_id']}", "warn")
        elif k == "metric":
            nid = ev["node_id"]
            if nid not in self.nodes:
                self.nodes[nid] = {"info": {}, "online": True}
            self.nodes[nid]["metrics"] = {"cpu": ev["cpu"], "ram": ev["ram"],
                                          "disk": ev["disk"]}
            self._refresh_tree()
            if nid == self.selected:
                self._update_cards(ev)
                self.chart_hist.append((ev["cpu"], ev["ram"], ev["disk"]))
        elif k == "result":
            self._log(f"[{ev.get('node_id')}] {ev.get('cmd')}: {ev.get('output')}", "info")
        elif k == "servers":
            items = ev.get("servers", [])
            self.found_lbl.config(text=f"Найдено серверов: {len(items)}")
            if items:
                self._log("Multicast: " + ", ".join(items[:5]), "info")

    def _log(self, text, tag="sys"):
        ts = datetime.now().strftime("%H:%M:%S")
        self.log.config(state="normal")
        self.log.insert("end", f"[{ts}] {text}\n", tag)
        self.log.see("end")
        self.log.config(state="disabled")
        self.log_lines.append(f"[{ts}] {text}")

    def _set_status(self, connected, text):
        self.status_dot.config(fg=OK if connected else ERR)
        self.status_lbl.config(text=text)

    def _refresh_tree(self):
        ids = list(self.nodes)
        for iid in self.tree.get_children():
            if self.tree.item(iid, "values")[0] not in ids:
                self.tree.delete(iid)
        for nid, node in self.nodes.items():
            m = node.get("metrics", {})
            vals = (nid,
                    f"{m.get('cpu', 0):.0f}", f"{m.get('ram', 0):.0f}",
                    f"{m.get('disk', 0):.0f}")
            tags = () if node.get("online", True) else ("offline",)
            if self.tree.exists(nid):
                self.tree.item(nid, values=vals, tags=tags)
            else:
                self.tree.insert("", "end", iid=nid, values=vals, tags=tags)

    def _on_select(self, _e=None):
        sel = self.tree.selection()
        if not sel:
            return
        self.selected = sel[0]
        m = self.nodes.get(self.selected, {}).get("metrics", {})
        self._update_cards(m)
        self.chart_hist.clear()

    def _update_cards(self, m):
        for lbl, key in ((self.cpu_val, "cpu"), (self.ram_val, "ram"),
                         (self.disk_val, "disk")):
            v = float(m.get(key, 0))
            lbl.config(text=f"{v:.0f}%")
            col = OK if v < 60 else (WARN if v < 85 else ERR)
            lbl.master.children  # noqa
            for child in lbl.master.winfo_children():
                if isinstance(child, tk.Label) and child.cget("text") == f"{v:.0f}%":
                    child.config(fg=col)
                    break

    def _redraw_chart(self):
        c = self.chart
        c.delete("all")
        w, h = c.winfo_width(), c.winfo_height()
        if w < 20 or h < 20:
            self.root.after(500, self._redraw_chart); return
        for i in range(5):
            y = 10 + (h - 20) * i / 4
            c.create_line(10, y, w - 10, y, fill=BG3)
            c.create_text(4, y, text=str(100 - i * 25), fill=MUTED,
                          anchor="w", font=("TkDefaultFont", 7))
        n = len(self.chart_hist)
        if n < 2:
            c.create_text(w / 2, h / 2, text="нет данных",
                          fill=MUTED, font=("TkDefaultFont", 10))
            self.root.after(500, self._redraw_chart); return
        for idx, color in enumerate((ACCENT, WARN, ERR)):
            pts = []
            for i, point in enumerate(self.chart_hist):
                x = 10 + (w - 20) * i / max(n - 1, 1)
                y = 10 + (h - 20) * (1 - point[idx] / 100)
                pts.extend([x, y])
            c.create_line(*pts, fill=color, width=2, smooth=True)
        self.root.after(500, self._redraw_chart)

    # --------------------------------------------------------------- сервер
    def start_server(self):
        if self.server:
            messagebox.showinfo("Сервер", "Уже запущен."); return
        try:
            port = int(self.port_var.get())
        except ValueError:
            messagebox.showerror("Ошибка", "Порт должен быть числом."); return
        server = MonitorServer(port, self.events.put)
        self.runner.submit(server.start())
        self.server = server
        self.btn_srv_start.config(state="disabled")
        self.btn_srv_stop.config(state="normal")

    def stop_server(self):
        if self.server:
            self.runner.submit(self.server.stop())
            self.server = None
        self.btn_srv_start.config(state="normal")
        self.btn_srv_stop.config(state="disabled")

    # --------------------------------------------------------------- клиент
    def connect(self):
        if self.client and self.client.connected:
            messagebox.showinfo("Подключение", "Уже подключено."); return
        try:
            port = int(self.port_var.get())
        except ValueError:
            messagebox.showerror("Ошибка", "Порт должен быть числом."); return
        host = self.host_var.get().strip()
        client = MonitorClient(host, port, self.events.put)
        try:
            fut = self.runner.submit(client.connect())
            fut.result(timeout=5)
        except Exception as exc:
            messagebox.showerror("Ошибка подключения", f"Не удалось: {exc}"); return
        self.client = client
        self.btn_connect.config(state="disabled")
        self.btn_disconnect.config(state="normal")

    def disconnect(self):
        if self.client:
            self.runner.submit(self.client.disconnect())
            self.client = None
        self.nodes.clear(); self._refresh_tree(); self.chart_hist.clear()
        self.btn_connect.config(state="normal")
        self.btn_disconnect.config(state="disabled")
        self._set_status(False, "Отключено")

    # --------------------------------------------------------------- команды
    def send_command(self, _e=None):
        text = self.cmd_entry.get().strip()
        if not text:
            return
        self.cmd_entry.delete(0, tk.END)
        if text == "/ping":
            threading.Thread(target=self._ping_worker, daemon=True).start()
        elif text == "/bot":
            threading.Thread(target=self._bot_worker, daemon=True).start()
        elif text == "/logs":
            self.do_upload()
        elif text == "/save":
            self.do_save()
        elif text == "/help":
            self._log("Команды: /ping /bot /logs /save", "info")
        elif text.startswith("/"):
            self._log(f"Неизвестная команда: {text}", "warn")
        else:
            self._log(f"? {text}", "sys")

    def _ping_worker(self):
        try:
            port = int(self.port_var.get()) + 1
        except ValueError:
            return
        host = self.host_var.get().strip()
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.settimeout(2.0)
        try:
            t0 = time.perf_counter()
            sock.sendto(b"ping", (host, port))
            sock.recvfrom(64)
            dt = (time.perf_counter() - t0) * 1000
            self.events.put({"kind": "system",
                             "text": f"PING {host}:{port} — {dt:.1f} мс"})
        except (socket.timeout, OSError) as exc:
            self.events.put({"kind": "system", "text": f"PING ошибка: {exc}"})
        finally:
            sock.close()

    def _bot_worker(self):
        url = load_settings().get("http_url", "")
        try:
            with urlopen(url, timeout=6) as r:
                text = r.read(2000).decode("utf-8", "ignore").strip()
            self.events.put({"kind": "system", "text": f"BOT: {text}"})
        except Exception as exc:
            self.events.put({"kind": "system", "text": f"BOT ошибка: {exc}"})

    def do_upload(self):
        path = filedialog.askopenfilename(title="Файл для загрузки на FTP")
        if not path:
            return
        threading.Thread(target=self._upload_worker, args=(path,), daemon=True).start()

    def _upload_worker(self, path):
        cfg = load_settings()["ftp"]
        if not cfg.get("host"):
            self.events.put({"kind": "system",
                             "text": "FTP не настроен (Настройки)."})
            return
        name = os.path.basename(path)
        try:
            ftp = FTP()
            ftp.connect(cfg["host"], int(cfg.get("port") or 21), timeout=10)
            ftp.login(cfg.get("user", ""), cfg.get("password", ""))
            if cfg.get("dir"):
                ftp.cwd(cfg["dir"])
            with open(path, "rb") as f:
                ftp.storbinary(f"STOR {name}", f)
            ftp.quit()
            self.events.put({"kind": "system",
                             "text": f"FTP: {name} загружен."})
        except Exception as exc:
            self.events.put({"kind": "system", "text": f"FTP ошибка: {exc}"})

    def do_save(self):
        threading.Thread(target=self._save_worker, daemon=True).start()

    def _save_worker(self):
        cfg = load_settings()["smtp"]
        if not cfg.get("host") or not cfg.get("to"):
            self.events.put({"kind": "system",
                             "text": "SMTP не настроен (Настройки)."})
            return
        msg = EmailMessage()
        msg["Subject"] = "Monitor report"
        msg["From"] = cfg.get("user") or "monitor@localhost"
        msg["To"] = cfg["to"]
        body = "\n".join(self.log_lines[-200:]) or "(пусто)"
        msg.set_content(body)
        try:
            port = int(cfg.get("port") or 587)
            if port == 465:
                s = smtplib.SMTP_SSL(cfg["host"], port, timeout=15)
            else:
                s = smtplib.SMTP(cfg["host"], port, timeout=15)
                s.starttls()
            if cfg.get("user"):
                s.login(cfg["user"], cfg.get("password", ""))
            s.send_message(msg); s.quit()
            self.events.put({"kind": "system", "text": "SMTP: отчёт отправлен."})
        except Exception as exc:
            self.events.put({"kind": "system", "text": f"SMTP ошибка: {exc}"})

    # --------------------------------------------------------------- настройки
    def open_settings(self):
        s = load_settings()
        win = tk.Toplevel(self.root)
        win.title("Настройки"); win.configure(bg=BG)
        win.transient(self.root); win.resizable(False, False)
        frm = tk.Frame(win, bg=BG, padx=12, pady=12)
        frm.pack(fill="both", expand=True)

        def add_row(parent, label, value, key):
            row = tk.Frame(parent, bg=BG)
            row.pack(fill="x", pady=2)
            tk.Label(row, text=label, bg=BG, fg=FG, width=14, anchor="w").pack(side="left")
            e = ttk.Entry(row, width=32)
            e.insert(0, str(value)); e.pack(side="left", fill="x", expand=True)
            return e

        tk.Label(frm, text="HTTP URL (/bot):", bg=BG, fg=MUTED).pack(anchor="w")
        e_http = ttk.Entry(frm, width=44); e_http.insert(0, s["http_url"])
        e_http.pack(fill="x", pady=(0, 8))

        entries = {}
        for title, group, rows in (
            ("FTP", "ftp", [("Хост","host"),("Порт","port"),("Логин","user"),
                            ("Пароль","password"),("Каталог","dir")]),
            ("SMTP", "smtp", [("Хост","host"),("Порт","port"),("Логин","user"),
                              ("Пароль","password"),("Кому","to")]),
            ("Пороги", "alerts", [("CPU %","cpu"),("RAM %","ram"),("DISK %","disk")]),
        ):
            box = tk.LabelFrame(frm, text=title, bg=BG, fg=ACCENT, padx=6, pady=6)
            box.pack(fill="x", pady=(6, 0))
            for label, key in rows:
                entries[(group, key)] = add_row(box, label, s[group].get(key, ""), key)

        def on_save():
            s["http_url"] = e_http.get().strip()
            for (group, key), e in entries.items():
                v = e.get().strip()
                if key == "port":
                    s[group][key] = int(v or 0)
                elif group == "alerts":
                    s[group][key] = int(v or 90)
                else:
                    s[group][key] = v
            save_settings(s); win.destroy()
            self._log("Настройки сохранены.", "ok")

        ttk.Button(frm, text="Сохранить", command=on_save).pack(pady=(12, 0))

    # --------------------------------------------------------------- Multicast
    def _mcast_loop(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind(("", MCAST_PORT))
            mreq = struct.pack("4s4s", socket.inet_aton(MCAST_GROUP),
                               socket.inet_aton("0.0.0.0"))
            sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)
        except OSError:
            sock.close(); return
        while True:
            try:
                data, _ = sock.recvfrom(1024)
            except OSError:
                break
            text = data.decode("utf-8", "ignore").strip()
            if not text.startswith("MONITOR_SERVER|"):
                continue
            parts = text.split("|")
            if len(parts) == 3:
                self.discovered[(parts[1], parts[2])] = time.time()
                now = time.time()
                self.discovered = {k: v for k, v in self.discovered.items()
                                   if now - v < 10}
                servers = sorted(f"{ip}:{p}" for ip, p in self.discovered)
                self.events.put({"kind": "servers", "servers": servers})

    # --------------------------------------------------------------- выход
    def on_close(self):
        try:
            self.disconnect()
        finally:
            if self.server:
                self.runner.submit(self.server.stop())
                self.server = None
            self.root.after(200, self.root.destroy)


def main():
    root = tk.Tk()
    MonitorApp(root)
    root.mainloop()


if __name__ == "__main__":
    main()