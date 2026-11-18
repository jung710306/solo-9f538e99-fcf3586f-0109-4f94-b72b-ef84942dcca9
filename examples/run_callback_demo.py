#!/usr/bin/env python3
"""终态回调端到端演示：提交带回调地址的构建，验证通知、去重与失败重试。

前置：API 与演示接收端均已启动（docker compose up，或本地分别启动）。

用法:
  python examples/run_callback_demo.py [API_BASE_URL] [RECEIVER_BASE_URL]
默认:
  API_BASE_URL=http://127.0.0.1:8000
  RECEIVER_BASE_URL=http://127.0.0.1:9000

演示流程：
1. 向接收端注入两次故障（返回 500），模拟"接收端暂不可用"；
2. 提交带 callback_url 的成功构建，轮询构建查询中的 callback 状态，
   观察 pending -> delivered，attempts 体现重试；
3. 到接收端查询通知，核对事件 ID、构建号、终态与载荷一致；
4. 再提交一个失败构建，确认失败终态同样通知，且事件 ID 各自独立。
"""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import httpx

TERMINAL = {"succeeded", "failed", "cancelled", "interrupted"}


def wait_build(client: httpx.Client, build_id: int, timeout: float = 30) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        detail = client.get(f"/builds/{build_id}").json()
        if detail["status"] in TERMINAL:
            return detail
        time.sleep(0.2)
    raise RuntimeError(f"构建 {build_id} 未在 {timeout}s 内结束")


def wait_delivered(client: httpx.Client, build_id: int, timeout: float = 60) -> dict:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        detail = client.get(f"/builds/{build_id}").json()
        cb = detail.get("callback")
        last = cb
        if cb and cb["status"] == "delivered":
            return cb
        time.sleep(0.5)
    raise RuntimeError(f"构建 {build_id} 回调未在 {timeout}s 内送达，最后状态: {last}")


def main(api_base: str, receiver_base: str) -> int:
    examples_dir = Path(__file__).resolve().parent
    payload = json.loads(
        (examples_dir / "callback_build.json").read_text(encoding="utf-8")
    )
    # 本地直跑时容器内主机名 receiver 不可达，替换为 127.0.0.1
    payload["callback_url"] = f"{receiver_base.rstrip('/')}/callbacks"

    with httpx.Client(base_url=api_base, timeout=30) as api, \
            httpx.Client(base_url=receiver_base, timeout=10) as rx:
        rx.post("/admin/reset")
        # 1. 注入两次故障：前两次投递应失败并保留 pending，第三次成功
        print("=== 1. 向接收端注入 2 次 500 故障 ===")
        print(rx.post("/admin/fail", params={"times": 2, "status": 500}).json())

        print("\n=== 2. 提交带回调的成功构建 ===")
        resp = api.post("/builds", json=payload)
        resp.raise_for_status()
        build_id = resp.json()["id"]
        print(f"构建 #{build_id} 已提交，callback_url={payload['callback_url']}")

        detail = wait_build(api, build_id)
        print(f"构建终态: {detail['status']} ({detail.get('detail')})")
        cb_before = detail["callback"]
        print(f"终态确认时回调状态: status={cb_before['status']} "
              f"event_id={cb_before['event_id']} attempts={cb_before['attempts']}")

        cb = wait_delivered(api, build_id)
        print(f"最终回调状态: status={cb['status']} attempts={cb['attempts']} "
              f"delivered_at={cb['delivered_at']}")
        assert cb["attempts"] >= 3, "两次故障后至少应投递 3 次"

        print("\n=== 3. 接收端按事件 ID 核对通知内容 ===")
        event = rx.get(f"/callbacks/{cb['event_id']}").json()
        body = event["payload"]
        print(json.dumps(event, ensure_ascii=False, indent=2))
        assert body["event"] == "build.terminal"
        assert body["build_id"] == build_id
        assert body["build_number"] == build_id
        assert body["status"] == "succeeded"
        assert event["headers"].get("Event-Id") == cb["event_id"]
        assert event["headers"].get("Idempotency-Key") == cb["event_id"]

        print("\n=== 4. 失败构建也发送终态通知，事件 ID 独立 ===")
        fail_payload = {
            "name": "demo-callback-failure",
            "callback_url": payload["callback_url"],
            "steps": [
                {"id": "boom", "command": "echo fail; exit 3",
                 "depends_on": [], "timeout_seconds": 10}
            ],
        }
        fail_id = api.post("/builds", json=fail_payload).json()["id"]
        fail_detail = wait_build(api, fail_id)
        fail_cb = wait_delivered(api, fail_id)
        print(f"失败构建 #{fail_id} 终态={fail_detail['status']} "
              f"回调 status={fail_cb['status']} event_id={fail_cb['event_id']}")
        assert fail_detail["status"] == "failed"
        assert fail_cb["event_id"] != cb["event_id"]
        fail_event = rx.get(f"/callbacks/{fail_cb['event_id']}").json()
        assert fail_event["payload"]["status"] == "failed"

        print("\n接收端全部通知:")
        print(json.dumps(rx.get("/callbacks").json(), ensure_ascii=False, indent=2))
        print("\n演示通过：终态确认后通知、失败重试沿用同一事件 ID、"
              "接收端可按事件 ID 去重。")
    return 0


if __name__ == "__main__":
    api_url = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
    rx_url = sys.argv[2] if len(sys.argv) > 2 else "http://127.0.0.1:9000"
    raise SystemExit(main(api_url, rx_url))
