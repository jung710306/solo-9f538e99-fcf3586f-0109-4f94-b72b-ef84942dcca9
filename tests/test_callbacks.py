"""终态回调端到端测试。

覆盖：
1. 成功构建后回调送达，构建查询可见通知状态与固定事件 ID；
2. 接收端故障（超时/5xx）时保留 pending，恢复后按同一事件 ID、同一载荷重试，
   接收端按事件 ID 去重（模拟"已处理但 API 未记下回执就重启"）；
3. 投递失败不改写构建结论；回调 pending 不占用两个执行名额；
4. API 重启后历史 pending 通知沿用同一事件 ID 续投；重启中断的构建也发终态通知；
5. 未指定回调地址的构建 callback 字段为 None；非法 callback_url 被 422 拒绝。

运行:
  python -m pytest tests/test_callbacks.py -v
"""
from __future__ import annotations

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import httpx
import pytest

from test_integration import ServerHarness, step, wait_build, _free_port

ROOT = Path(__file__).resolve().parent.parent


class _State:
    """接收端测试桩的共享状态（加锁）。"""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.events: dict[str, dict] = {}
        self.fail_remaining = 0
        self.fail_status = 500
        self.delay_seconds = 0.0


STATE = _State()


class _ReceiverHandler(BaseHTTPRequestHandler):
    def log_message(self, *args):  # 静默访问日志
        pass

    def _send(self, status: int, obj: dict) -> None:
        data = json.dumps(obj).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):  # noqa: N802
        if self.path == "/callbacks":
            with STATE.lock:
                self._send(200, {"events": list(STATE.events.values())})
            return
        if self.path.startswith("/callbacks/"):
            event_id = self.path.removeprefix("/callbacks/")
            with STATE.lock:
                event = STATE.events.get(event_id)
            if event is None:
                self._send(404, {"detail": "not found"})
            else:
                self._send(200, event)
            return
        self._send(404, {"detail": "unknown"})

    def do_POST(self):  # noqa: N802
        if self.path != "/callbacks":
            self._send(404, {"detail": "unknown"})
            return
        length = int(self.headers.get("Content-Length", "0") or "0")
        body = self.rfile.read(length) if length else b""
        event_id = (
            self.headers.get("Event-Id")
            or self.headers.get("Idempotency-Key")
            or "missing"
        )
        # 模拟接收端处理慢/超时：API 端应记超时错误并保留 pending
        with STATE.lock:
            delay = STATE.delay_seconds
        if delay:
            time.sleep(delay)
        with STATE.lock:
            if STATE.fail_remaining > 0:
                STATE.fail_remaining -= 1
                status = STATE.fail_status
                self._send(status, {"detail": "injected failure"})
                return
        payload = json.loads(body.decode())
        with STATE.lock:
            if event_id in STATE.events:
                STATE.events[event_id]["duplicate_count"] += 1
                STATE.events[event_id]["last_received_at"] = time.time()
                self._send(200, {"ok": True, "duplicate": True})
                return
            STATE.events[event_id] = {
                "event_id": event_id,
                "payload": payload,
                "headers": {
                    "Event-Id": self.headers.get("Event-Id"),
                    "Idempotency-Key": self.headers.get("Idempotency-Key"),
                    "Content-Type": self.headers.get("Content-Type"),
                },
                "duplicate_count": 0,
                "first_received_at": time.time(),
                "last_received_at": time.time(),
            }
        self._send(200, {"ok": True, "duplicate": False})


class ReceiverHarness:
    """线程内运行的演示接收端，随测试生灭。"""

    def __init__(self) -> None:
        self.port = _free_port()
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.server = ThreadingHTTPServer(("127.0.0.1", self.port), _ReceiverHandler)
        self.thread = threading.Thread(
            target=self.server.serve_forever, daemon=True, name="test-receiver"
        )

    def start(self) -> None:
        self.thread.start()

    def stop(self) -> None:
        self.server.shutdown()
        self.server.server_close()

    def reset(self) -> None:
        with STATE.lock:
            STATE.events.clear()
            STATE.fail_remaining = 0
            STATE.fail_status = 500
            STATE.delay_seconds = 0.0

    def inject_failure(self, times: int, status: int = 500) -> None:
        with STATE.lock:
            STATE.fail_remaining = times
            STATE.fail_status = status

    def set_delay(self, seconds: float) -> None:
        with STATE.lock:
            STATE.delay_seconds = seconds

    def get_event(self, event_id: str) -> dict | None:
        with STATE.lock:
            ev = STATE.events.get(event_id)
            return json.loads(json.dumps(ev)) if ev else None

    def event_count(self) -> int:
        with STATE.lock:
            return len(STATE.events)


def _callback_env(receiver: ReceiverHarness) -> dict:
    # 重试节奏调小，让测试快速观察 pending -> delivered
    return {
        "PIPELINE_CALLBACK_TIMEOUT_SECONDS": "2",
        "PIPELINE_CALLBACK_RETRY_BASE_SECONDS": "0.5",
        "PIPELINE_CALLBACK_RETRY_FACTOR": "2",
        "PIPELINE_CALLBACK_RETRY_MAX_SECONDS": "5",
        "PIPELINE_CALLBACK_SWEEP_SECONDS": "2",
    }


@pytest.fixture(scope="module")
def stack(tmp_path_factory):
    receiver = ReceiverHarness()
    receiver.start()
    srv = ServerHarness(
        tmp_path_factory.mktemp("cb-data"),
        _free_port(),
        extra_env=_callback_env(receiver),
    )
    srv.start()
    yield srv, receiver
    srv.stop()
    receiver.stop()


def _post(client: httpx.Client, name: str, steps: list[dict],
          callback_url: str | None) -> int:
    payload: dict = {"name": name, "steps": steps}
    if callback_url is not None:
        payload["callback_url"] = callback_url
    r = client.post("/builds", json=payload)
    assert r.status_code == 201, r.text
    return r.json()["id"]


def _wait_callback(client: httpx.Client, build_id: int,
                   want: str = "delivered", timeout: float = 30) -> dict:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        cb = client.get(f"/builds/{build_id}").json()["callback"]
        last = cb
        if cb and cb["status"] == want:
            return cb
        time.sleep(0.2)
    raise AssertionError(f"回调未进入 {want}，最后状态: {last}")


# ------------------------------------------------- 1. 成功送达与查询可见性

def test_callback_delivered_on_success_and_visible_in_query(stack):
    srv, receiver = stack
    receiver.reset()
    bid = _post(srv.client, "cb-success",
                [step("a", "echo hello"), step("b", "echo ok", ["a"])],
                f"{receiver.base_url}/callbacks")
    detail = wait_build(srv.client, bid)
    assert detail["status"] == "succeeded"

    # 终态确认的瞬间通知已登记：字段立即可见（可能 pending 或已 delivered）
    assert detail["callback"] is not None
    assert detail["callback"]["url"] == f"{receiver.base_url}/callbacks"
    assert detail["callback"]["event_id"]
    assert detail["callback"]["status"] in {"pending", "delivered"}

    cb = _wait_callback(srv.client, bid)
    assert cb["attempts"] >= 1 and cb["delivered_at"]
    event = receiver.get_event(cb["event_id"])
    assert event is not None
    # 载荷含构建号、终态与固定事件 ID；头部同步携带事件 ID 供去重
    assert event["payload"]["event"] == "build.terminal"
    assert event["payload"]["build_id"] == bid
    assert event["payload"]["build_number"] == bid
    assert event["payload"]["status"] == "succeeded"
    assert event["headers"]["Event-Id"] == cb["event_id"]
    assert event["headers"]["Idempotency-Key"] == cb["event_id"]

    # 列表接口同样可见回调状态
    listed = srv.client.get("/builds", params={"limit": 5}).json()
    row = next(b for b in listed if b["id"] == bid)
    assert row["callback"]["status"] == "delivered"


# ------------------------------------------------- 2. 失败终态也发通知

def test_callback_sent_on_failed_build(stack):
    srv, receiver = stack
    receiver.reset()
    bid = _post(srv.client, "cb-fail",
                [step("bad", "echo boom; exit 2")],
                f"{receiver.base_url}/callbacks")
    detail = wait_build(srv.client, bid)
    assert detail["status"] == "failed"  # 构建结论不受通知子系统影响
    cb = _wait_callback(srv.client, bid)
    event = receiver.get_event(cb["event_id"])
    assert event["payload"]["status"] == "failed"
    assert event["payload"]["build_number"] == bid


# --------------------------------- 3. 接收端故障：pending 保留 + 同事件 ID 重试

def test_pending_retry_keeps_event_id_and_dedups(stack):
    srv, receiver = stack
    receiver.reset()
    # 前两次投递全部失败：API 必须保留 pending，恢复后沿用同一事件 ID 重试
    receiver.inject_failure(2, 500)
    bid = _post(srv.client, "cb-retry", [step("a", "true")],
                f"{receiver.base_url}/callbacks")
    detail = wait_build(srv.client, bid)
    assert detail["status"] == "succeeded"

    # 故障期间查询可见 pending 与失败原因，构建结论不被改写
    deadline = time.time() + 5
    pending_seen = None
    while time.time() < deadline:
        cb = srv.client.get(f"/builds/{bid}").json()["callback"]
        if cb["status"] == "pending" and cb["attempts"] >= 1:
            pending_seen = cb
            break
        time.sleep(0.1)
    assert pending_seen is not None, "未观察到带失败次数的 pending 状态"
    assert "500" in (pending_seen["last_error"] or "")
    assert srv.client.get(f"/builds/{bid}").json()["status"] == "succeeded"

    cb = _wait_callback(srv.client, bid, timeout=20)
    assert cb["attempts"] >= 3, f"故障两次后应至少投递 3 次，实际 {cb['attempts']}"
    event = receiver.get_event(cb["event_id"])
    # 接收端只收到一个事件 ID：重试逐字重发，接收端按事件 ID 去重
    assert receiver.event_count() == 1
    assert event["duplicate_count"] == 0  # 前两次 500 未被接收端记录为成功事件
    # 每次重试载荷一致（构建号/终态/事件 ID 不变）
    assert event["payload"]["event_id"] == cb["event_id"]
    assert event["payload"]["build_number"] == bid


def test_receiver_timeout_keeps_pending_and_retries(stack):
    srv, receiver = stack
    receiver.reset()
    # 接收端处理时长超过 API 的回调超时：按超时错误保留 pending
    receiver.set_delay(5)
    bid = _post(srv.client, "cb-timeout", [step("a", "true")],
                f"{receiver.base_url}/callbacks")
    wait_build(srv.client, bid)
    deadline = time.time() + 8
    saw_timeout_error = False
    while time.time() < deadline:
        cb = srv.client.get(f"/builds/{bid}").json()["callback"]
        if cb["status"] == "pending" and cb["last_error"] and "超时" in cb["last_error"]:
            saw_timeout_error = True
            break
        time.sleep(0.2)
    assert saw_timeout_error, "接收端超时时应保留 pending 并记录超时原因"
    # 解除慢响应后，重试应成功且仍是同一事件 ID
    receiver.set_delay(0)
    cb = _wait_callback(srv.client, bid, timeout=20)
    assert receiver.get_event(cb["event_id"]) is not None


# --------------------------------- 4. pending 不占执行名额、不改构建结论

def test_pending_callback_does_not_consume_execution_slots(stack):
    srv, receiver = stack
    receiver.reset()
    # 让接收端持续慢响应，回调将长期 pending
    receiver.set_delay(10)
    t0 = time.time()
    bid_pending = _post(srv.client, "cb-blocking",
                        [step("a", "echo blocked; sleep 0.2")],
                        f"{receiver.base_url}/callbacks")
    wait_build(srv.client, bid_pending)
    # 回调 pending 期间再提交两个并行步骤的新构建：两个执行名额必须立即可用
    bid_fast = _post(srv.client, "cb-slots-free", [
        step("x", "echo x; sleep 0.6"),
        step("y", "echo y; sleep 0.6"),
    ], f"{receiver.base_url}/callbacks")
    detail = wait_build(srv.client, bid_fast, timeout=20)
    elapsed = time.time() - t0
    assert detail["status"] == "succeeded"
    # 若回调占用名额，两步只能串行（>=1.2s 额外开销）；并行时整段应很快
    assert elapsed < 6, f"回调疑似占用执行名额，耗时 {elapsed:.2f}s"
    # pending 构建的结论依旧是 succeeded，不被投递失败改写
    pending_detail = srv.client.get(f"/builds/{bid_pending}").json()
    assert pending_detail["status"] == "succeeded"
    assert pending_detail["callback"]["status"] == "pending"
    receiver.set_delay(0)
    # 清理：等待两条通知最终送达，避免污染后续断言
    _wait_callback(srv.client, bid_pending, timeout=30)
    _wait_callback(srv.client, bid_fast, timeout=30)


# ------------------------------------------------- 5. 无回调地址的构建

def test_build_without_callback_url_has_null_callback(stack):
    srv, receiver = stack
    bid = _post(srv.client, "cb-none", [step("a", "true")], None)
    detail = wait_build(srv.client, bid)
    assert detail["status"] == "succeeded"
    assert detail["callback"] is None


def test_invalid_callback_url_rejected(stack):
    srv, _ = stack
    for bad in ["ftp://127.0.0.1/x", "not-a-url", "file:///etc/passwd"]:
        r = srv.client.post("/builds", json={
            "name": "cb-bad-url",
            "steps": [step("a", "true")],
            "callback_url": bad,
        })
        assert r.status_code == 422, (bad, r.text)


# ---------------- 6. 重启续投：同一事件 ID；重启中断也发终态通知

def test_restart_resumes_pending_with_same_event_id(tmp_path_factory):
    receiver = ReceiverHarness()
    receiver.start()
    data_dir = tmp_path_factory.mktemp("cb-restart-data")
    port = _free_port()
    srv = ServerHarness(data_dir, port, extra_env=_callback_env(receiver))
    srv.start()
    try:
        receiver.reset()
        # 持续故障：通知在首次 API 生命周期内无法送达
        receiver.inject_failure(100, 503)
        bid = _post(srv.client, "cb-restart", [step("a", "true")],
                    f"{receiver.base_url}/callbacks")
        wait_build(srv.client, bid)
        cb_before = _wait_callback(srv.client, bid, want="pending", timeout=10)
        event_id_before = cb_before["event_id"]
        payload_attempts = cb_before["attempts"]
        assert payload_attempts >= 1
    finally:
        srv.stop()

    # 接收端恢复正常，模拟"接收端已能处理"；API 带着未记下回执的 pending 通知重启
    receiver.inject_failure(0)
    srv2 = ServerHarness(data_dir, port, extra_env=_callback_env(receiver))
    srv2.start()
    try:
        cb_after = _wait_callback(srv2.client, bid, timeout=25)
        assert cb_after["status"] == "delivered"
        # 关键：重试沿用同一事件 ID，接收端可去重
        assert cb_after["event_id"] == event_id_before
        event = receiver.get_event(event_id_before)
        assert event is not None
        assert event["payload"]["build_number"] == bid
        assert event["payload"]["status"] == "succeeded"
    finally:
        srv2.stop()
        receiver.stop()


def test_interrupted_build_emits_callback_on_restart(tmp_path_factory):
    receiver = ReceiverHarness()
    receiver.start()
    data_dir = tmp_path_factory.mktemp("cb-interrupt-data")
    port = _free_port()
    srv = ServerHarness(data_dir, port, extra_env=_callback_env(receiver))
    srv.start()
    try:
        receiver.reset()
        bid = _post(srv.client, "cb-interrupted",
                    [step("a", "sleep 30"), step("b", "sleep 30")],
                    f"{receiver.base_url}/callbacks")
        # 等步骤真正跑起来再重启 API
        deadline = time.time() + 10
        while time.time() < deadline:
            statuses = {s["status"] for s in
                        srv.client.get(f"/builds/{bid}").json()["steps"]}
            if "running" in statuses:
                break
            time.sleep(0.1)
        else:
            raise AssertionError("步骤未进入 running")
    finally:
        srv.stop()

    srv2 = ServerHarness(data_dir, port, extra_env=_callback_env(receiver))
    srv2.start()
    try:
        detail = wait_build(srv2.client, bid, timeout=20)
        assert detail["status"] == "interrupted"
        cb = _wait_callback(srv2.client, bid, timeout=25)
        event = receiver.get_event(cb["event_id"])
        assert event is not None
        assert event["payload"]["status"] == "interrupted"
        assert event["payload"]["build_number"] == bid
    finally:
        srv2.stop()
        receiver.stop()
