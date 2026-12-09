#!/usr/bin/env python3
"""常驻 Linux 模拟测力仪表（Unix socket 版）。

每台仪表：
  * 监听自己的 Unix domain socket（/var/run/force/<meter_id>.sock）；
  * 最多接受 2 路并发连接，第 3 路立即返回 ERR FULL 并关闭；
  * 连接建立后必须等待 READY_DELAY 秒，期间读命令返回 NOT_READY，
    客户端需重试，满 100ms 后才供数；
  * 行协议：INFO / READ FORCE / READ ZERO / STAT / HOLD <token>，
    每条命令以换行结束，每条响应一行；
  * 支持挂起：HOLD <token> 会把该读请求挂住，直到控制目录里出现
    release-<token> 文件（看板测试脚本放行用）；
  * 读数带仪表号前缀，便于看板和日志直接区分新旧机。

该模块只依赖标准库，容器内直接用 python3 运行。

统计审计（看板优化统计用）：
  每台仪表把累计计数与当前占用数原子写到自己 socket 目录下的
  stats-<meter_id>.json，另起心跳线程每 HEARTBEAT_SECONDS 刷新一次。
  看板读取该文件即可拿到统计，不需要再为查询占用一路连接，
  因此满两路时也能看到计数；心跳超过 STATS_STALE_SECONDS 没更新
  即视为仪表停机不可用。原有 STAT 命令保持不变。
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import socket
import threading
import time
import uuid

READY_DELAY = 0.100          # 建连后 100ms 内不可读
MAX_CHANNELS = 2             # 每台仪表最多两路连接
HOLD_MAX_SECONDS = 120       # 挂起保护上限，避免死等
HEARTBEAT_SECONDS = 0.25     # 审计日志心跳间隔（看板据此判断仪表是否在线）


class Meter:
    def __init__(self, meter_id: str, socket_path: str,
                 control_dir: str, base_force: float) -> None:
        self.meter_id = meter_id
        self.socket_path = socket_path
        self.control_dir = control_dir
        self.base_force = base_force
        self.stats_path = os.path.join(os.path.dirname(socket_path),
                                       f"stats-{meter_id}.json")
        self._slots = threading.Semaphore(MAX_CHANNELS)
        self._lock = threading.Lock()
        self.connections_total = 0     # 累计建连数
        self.connections_active = 0    # 当前连接数
        self.connections_rejected = 0  # 因满两路被拒
        self.reads_total = 0           # 成功读数次数
        self.held_total = 0            # 累计挂起次数
        self._stop = threading.Event()
        self._read_counter = 0
        self._published = None         # 上次写盘内容，避免无变化狂写
        self._instance = uuid.uuid4().hex[:12]  # 本进程实例号

    # ------------------------------------------------------------------ #
    def _force_value(self) -> float:
        """确定性 + 轻微漂移的力值，两台仪表基线不同，一眼可辨。"""
        with self._lock:
            self._read_counter += 1
            n = self._read_counter
        drift = 0.01 * (n % 7) + 0.005 * (time.time() % 1.0)
        return round(self.base_force + drift, 3)

    def _zero_value(self) -> float:
        # 零点漂移极小
        return round(0.001 * (self._read_counter % 3), 4)

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "meter_id": self.meter_id,
                "socket": self.socket_path,
                "connections_total": self.connections_total,
                "connections_active": self.connections_active,
                "connections_rejected": self.connections_rejected,
                "reads_total": self.reads_total,
                "held_total": self.held_total,
                "max_channels": MAX_CHANNELS,
                "ready_delay_ms": int(READY_DELAY * 1000),
            }

    # ------------------------------------------------------------------ #
    # 统计审计文件：原子写、带心跳时间，供看板免连接读取
    # ------------------------------------------------------------------ #
    def publish_stats(self, running: bool = True, force: bool = False) -> None:
        payload = dict(self.snapshot())
        payload.update({
            "instance": self._instance,
            "pid": os.getpid(),
            "running": running,
            "updated_at": time.time(),
            "updated_monotonic": time.monotonic(),
        })
        text = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        if text == self._published and not force:
            return
        self._published = text
        tmp = self.stats_path + ".tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as fh:
                fh.write(text)
            os.replace(tmp, self.stats_path)
        except OSError:
            return  # 目录暂不可写时等下一轮心跳

    def _heartbeat(self) -> None:
        while not self._stop.is_set():
            # 每次都重写：idle 时计数不变，但时间戳必须持续前进才能证明存活
            self.publish_stats(running=True, force=True)
            self._stop.wait(HEARTBEAT_SECONDS)
        # 循环退出后由 serve() 统一写 running=false（主循环与心跳线程
        # 可能同时看到 stop 事件，避免两处并发写同一临时文件）

    # ------------------------------------------------------------------ #
    def _handle(self, conn: socket.socket) -> None:
        connected_at = time.monotonic()
        f = conn.makefile("rwb", buffering=0)
        try:
            while not self._stop.is_set():
                line = f.readline()
                if not line:  # 对端关闭
                    return
                cmd = line.decode("ascii", "replace").strip()
                if not cmd:
                    continue
                upper = cmd.upper()
                if upper == "INFO":
                    self._send(f, f"OK ID={self.meter_id} "
                                  f"READY_DELAY_MS={int(READY_DELAY*1000)} "
                                  f"MAX_CHANNELS={MAX_CHANNELS}")
                elif upper.startswith("READ"):
                    self._handle_read(f, upper, connected_at)
                elif upper == "STAT":
                    self._send(f, "OK STAT " + json.dumps(
                        self.snapshot(), separators=(",", ":")))
                elif upper.startswith("HOLD"):
                    token = cmd[4:].strip() or "default"
                    self._handle_hold(f, token)
                elif upper == "PING":
                    self._send(f, "OK PONG")
                else:
                    self._send(f, "ERR UNKNOWN_CMD")
        except (BrokenPipeError, ConnectionResetError, OSError):
            return
        finally:
            f.close()

    def _handle_read(self, f, upper: str, connected_at: float) -> None:
        waited = time.monotonic() - connected_at
        if waited < READY_DELAY:
            self._send(f, f"NOT_READY WAIT_MS={int((READY_DELAY-waited)*1000)}")
            return
        with self._lock:
            self.reads_total += 1
        self.publish_stats()
        if upper in ("READ FORCE", "READ"):
            self._send(f, f"OK METER={self.meter_id} KIND=FORCE "
                          f"VALUE={self._force_value():.3f}")
        elif upper == "READ ZERO":
            self._send(f, f"OK METER={self.meter_id} KIND=ZERO "
                          f"VALUE={self._zero_value():.4f}")
        else:
            self._send(f, "ERR BAD_READ")

    def _handle_hold(self, f, token: str) -> None:
        with self._lock:
            self.held_total += 1
        self.publish_stats()
        release_file = os.path.join(self.control_dir, f"release-{token}")
        deadline = time.monotonic() + HOLD_MAX_SECONDS
        # 放行方式：控制目录出现 release-<token> 文件
        while time.monotonic() < deadline:
            if os.path.exists(release_file):
                self._send(f, f"OK METER={self.meter_id} KIND=FORCE "
                              f"VALUE={self._force_value():.3f} HELD_RELEASED=1")
                return
            time.sleep(0.02)
        self._send(f, "ERR HOLD_TIMEOUT")

    @staticmethod
    def _send(f, text: str) -> None:
        f.write((text + "\n").encode("ascii"))

    # ------------------------------------------------------------------ #
    def serve(self) -> None:
        os.makedirs(os.path.dirname(self.socket_path), exist_ok=True)
        os.makedirs(self.control_dir, exist_ok=True)
        if os.path.exists(self.socket_path):
            os.unlink(self.socket_path)
        srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        srv.bind(self.socket_path)
        os.chmod(self.socket_path, 0o666)
        srv.listen(MAX_CHANNELS + 4)
        srv.settimeout(0.5)
        print(f"[{self.meter_id}] listening on {self.socket_path}", flush=True)

        # 启动前先清掉上一次实例留下的审计文件，避免看板把陈旧计数当成本机数据
        try:
            os.unlink(self.stats_path)
        except OSError:
            pass
        threading.Thread(target=self._heartbeat, daemon=True).start()

        # 停机信号只置事件；主循环在退出前负责写最后一笔 running=false
        def _shutdown(*_):
            self._stop.set()

        signal.signal(signal.SIGTERM, _shutdown)
        signal.signal(signal.SIGINT, _shutdown)

        while not self._stop.is_set():
            try:
                conn, _ = srv.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            if self._slots.acquire(blocking=False):
                with self._lock:
                    self.connections_total += 1
                    self.connections_active += 1
                self.publish_stats()  # 占用数变化立即落盘（不等心跳）
                t = threading.Thread(target=self._channel,
                                     args=(conn,), daemon=True)
                t.start()
            else:
                with self._lock:
                    self.connections_rejected += 1
                self.publish_stats()
                try:
                    conn.sendall(b"ERR FULL CHANNELS=2\n")
                finally:
                    conn.close()
        srv.close()
        if os.path.exists(self.socket_path):
            os.unlink(self.socket_path)
        # 停机时立即标 running=false，看板不必等心跳超时
        self._stop.set()
        self._published = None
        self.publish_stats(running=False, force=True)
        print(f"[{self.meter_id}] stopped", flush=True)

    def _channel(self, conn: socket.socket) -> None:
        try:
            self._handle(conn)
        finally:
            conn.close()
            with self._lock:
                self.connections_active -= 1
            self._slots.release()
            self.publish_stats()  # 通道放行/断开后占用数立即更新


def main() -> None:
    p = argparse.ArgumentParser(description="模拟测力仪表")
    p.add_argument("--id", dest="meter_id", required=True,
                   help="仪表号，例如 M-OLD / M-NEW")
    p.add_argument("--socket", dest="socket_path", required=True)
    p.add_argument("--control-dir", dest="control_dir", required=True)
    p.add_argument("--base-force", type=float, required=True,
                   help="力值基线 N，新旧机设不同值便于辨认")
    args = p.parse_args()
    Meter(args.meter_id, args.socket_path,
          args.control_dir, args.base_force).serve()


if __name__ == "__main__":
    main()
