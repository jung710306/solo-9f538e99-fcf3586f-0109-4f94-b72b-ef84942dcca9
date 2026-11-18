"""本地演示接收端：模拟烧录服务接收构建终态回调。

仅依赖 Python 标准库，随 Docker Compose 一起启动，便于在 /docs 提交带
``callback_url`` 的构建后观察整条通知链路。

能力：
- ``POST /callbacks``   接收终态通知；按 ``Event-Id`` 去重，重复事件只计数不覆盖
- ``GET  /callbacks``   查看全部已收通知（含首次/末次到达时间与投递次数）
- ``GET  /callbacks/{event_id}`` 查看单条通知
- ``POST /admin/fail?status=500`` 注入故障（之后 N 次投递返回该状态码），
  用于验证 API 端保留 pending 并按同一事件 ID 重试
- ``POST /admin/reset`` 清空已收通知与故障注入
- ``GET  /health``      健康检查

注意：演示服务用内存存储，容器重启后记录清空；生产接收端应自行持久化并按
事件 ID 幂等处理。
"""
from __future__ import annotations

import json
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


class CallbackStore:
    """线程安全的内存通知存储，按事件 ID 去重。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._events: dict[str, dict] = {}
        # 故障注入：还需失败的次数与返回码
        self._fail_remaining = 0
        self._fail_status = 500

    def maybe_fail(self) -> int | None:
        with self._lock:
            if self._fail_remaining > 0:
                self._fail_remaining -= 1
                return self._fail_status
            return None

    def inject_failure(self, times: int, status: int) -> None:
        with self._lock:
            self._fail_remaining = max(0, times)
            self._fail_status = status

    def reset(self) -> None:
        with self._lock:
            self._events.clear()
            self._fail_remaining = 0
            self._fail_status = 500

    def record(self, event_id: str, headers: dict[str, str], body: bytes) -> dict:
        """记录一次投递；同一 event_id 重复到达只累加计数，保留首达内容。"""
        with self._lock:
            existing = self._events.get(event_id)
            if existing is not None:
                existing["duplicate_count"] += 1
                existing["last_received_at"] = _now()
                return {"duplicate": True, "event": existing.copy()}
            try:
                payload = json.loads(body.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                payload = {"_raw": body.decode("utf-8", errors="replace")}
            event = {
                "event_id": event_id,
                "first_received_at": _now(),
                "last_received_at": _now(),
                "duplicate_count": 0,
                "headers": headers,
                "payload": payload,
            }
            self._events[event_id] = event
            return {"duplicate": False, "event": event.copy()}

    def list_events(self) -> list[dict]:
        with self._lock:
            return list(self._events.values())

    def get_event(self, event_id: str) -> dict | None:
        with self._lock:
            ev = self._events.get(event_id)
            return ev.copy() if ev is not None else None


STORE = CallbackStore()


class Handler(BaseHTTPRequestHandler):
    server_version = "callback-receiver/1.0"

    def _send_json(self, status: int, obj: dict | list) -> None:
        data = json.dumps(obj, ensure_ascii=False, indent=2).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, fmt: str, *args) -> None:  # 精简访问日志
        print(f"[receiver] {self.address_string()} {fmt % args}")

    def do_GET(self) -> None:  # noqa: N802 - http.server 约定命名
        parsed = urlparse(self.path)
        if parsed.path == "/health":
            self._send_json(200, {"status": "ok", "service": "callback-receiver"})
            return
        if parsed.path == "/callbacks":
            self._send_json(200, {"events": STORE.list_events()})
            return
        if parsed.path.startswith("/callbacks/"):
            event_id = parsed.path.removeprefix("/callbacks/")
            event = STORE.get_event(event_id)
            if event is None:
                self._send_json(404, {"detail": "事件不存在"})
            else:
                self._send_json(200, event)
            return
        self._send_json(404, {"detail": "未知路径"})

    def do_POST(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        if parsed.path == "/callbacks":
            length = int(self.headers.get("Content-Length", "0") or "0")
            body = self.rfile.read(length) if length else b""
            event_id = (
                self.headers.get("Event-Id")
                or self.headers.get("Idempotency-Key")
                or "missing-event-id"
            )
            fail_status = STORE.maybe_fail()
            if fail_status is not None:
                # 模拟接收端暂不可用：API 应保留 pending 并稍后按同一事件 ID 重试
                self._send_json(
                    fail_status, {"detail": f"注入故障: 模拟 {fail_status}"}
                )
                print(f"[receiver] 注入故障 {fail_status}，event_id={event_id}")
                return
            result = STORE.record(
                event_id,
                {k: v for k, v in self.headers.items()},
                body,
            )
            print(
                f"[receiver] 收到 event_id={event_id} "
                f"duplicate={result['duplicate']} "
                f"payload={json.dumps(result['event']['payload'], ensure_ascii=False)}"
            )
            self._send_json(200, {"ok": True, **result})
            return
        if parsed.path == "/admin/fail":
            qs = parse_qs(parsed.query)
            times = int(qs.get("times", ["1"])[0])
            fail_status = int(qs.get("status", ["500"])[0])
            STORE.inject_failure(times, fail_status)
            self._send_json(
                200, {"ok": True, "fail_times": times, "fail_status": fail_status}
            )
            return
        if parsed.path == "/admin/reset":
            STORE.reset()
            self._send_json(200, {"ok": True})
            return
        self._send_json(404, {"detail": "未知路径"})


def main() -> None:
    import os

    host = os.environ.get("RECEIVER_HOST", "0.0.0.0")
    port = int(os.environ.get("RECEIVER_PORT", "9000"))
    server = ThreadingHTTPServer((host, port), Handler)
    print(f"[receiver] 烧录服务演示接收端监听 http://{host}:{port}")
    print("[receiver] 通知列表: GET /callbacks  故障注入: POST /admin/fail?times=N")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
