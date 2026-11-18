"""终态回调投递器：构建真正结束后通知烧录服务。

可靠性语义：
- 仅在步骤进程组已清空、构建终态已落库后由调度器/恢复流程调用一次。
- 事件 ID 与完整载荷在**首次投递之前**写入 SQLite；之后每次重试逐字重发
  同一载荷与同一事件 ID（同时放入 ``Event-Id`` / ``Idempotency-Key`` 头），
  接收端可据此去重——即使"接收端已处理但 API 未记下回执就重启"。
- 接收端超时/暂不可用（连接失败、5xx 等）时记录保留为 ``pending``，
  按指数退避持续重试；投递状态独立于构建结论，绝不改写构建状态。
- 投递任务不持有调度信号量，不占用两个执行名额；名额在终态确认时即已释放。
- 启动时扫描历史 ``pending`` 通知并重新入队，重启恢复后自动续投。
"""
from __future__ import annotations

import asyncio
import json
import logging
import uuid
from datetime import datetime, timezone
from typing import Any, Optional

import httpx

from . import config
from .db import Database

logger = logging.getLogger("pipeline.callback")

# 固定事件类型，接收端可按事件类型路由
EVENT_TERMINAL = "build.terminal"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


class CallbackDispatcher:
    def __init__(self, db: Database) -> None:
        self.db = db
        self._client: Optional[httpx.AsyncClient] = None
        self._sweeper: Optional[asyncio.Task[None]] = None
        self._inflight: set[asyncio.Task[None]] = set()
        self._stopping = asyncio.Event()

    # ------------------------------------------------------------- 生命周期

    async def start(self) -> None:
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(config.CALLBACK_TIMEOUT_SECONDS),
            headers={"User-Agent": "firmware-pipeline-callback/1.0"},
        )
        # 重启续投：历史 pending 通知先入队，再启动周期兜底扫描
        for row in await self.db.list_pending_callbacks():
            self._spawn_worker(row)
        self._sweeper = asyncio.create_task(self._sweep_loop(), name="callback-sweeper")

    async def stop(self) -> None:
        """关闭投递器。在途任务直接取消：状态已在库中，重启后由扫描续投。"""
        self._stopping.set()
        if self._sweeper is not None:
            self._sweeper.cancel()
        for task in tuple(self._inflight):
            task.cancel()
        if self._inflight:
            await asyncio.gather(*tuple(self._inflight), return_exceptions=True)
        if self._sweeper is not None:
            await asyncio.gather(self._sweeper, return_exceptions=True)
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    # ------------------------------------------------------------- 对外入口

    async def notify_build_terminal(self, build_id: int) -> None:
        """构建终态确认后的登记入口。任何异常都不得冒泡影响构建主流程。"""
        try:
            build = await self.db.get_build(build_id)
            if build is None or not build["callback_url"]:
                return
            existing = await self.db.get_callback(build_id)
            if existing is not None:
                # 终态路径重复触发（理论上不会）：沿用既有事件与任务，不重复登记
                self._spawn_worker(existing)
                return
            event_id = str(uuid.uuid4())
            payload = {
                "event": EVENT_TERMINAL,
                "event_id": event_id,
                "build_id": build_id,
                # 构建号即构建主键，单独再放一个语义化字段方便接收端取值
                "build_number": build_id,
                "name": build["name"],
                "status": build["status"],
                "finished_at": build["finished_at"],
            }
            created = await self.db.create_callback(
                build_id=build_id,
                event_id=event_id,
                callback_url=build["callback_url"],
                payload=json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
                now=_now(),
            )
            if not created:  # 竞态下已被别处登记
                row = await self.db.get_callback(build_id)
                if row is not None:
                    self._spawn_worker(row)
                return
            row = await self.db.get_callback(build_id)
            if row is not None:
                self._spawn_worker(row)
        except Exception:  # 兜底：回调子系统故障不能影响构建结论
            logger.exception("登记构建 %s 的终态回调失败", build_id)

    # ------------------------------------------------------------- 内部实现

    def _spawn_worker(self, row: Any) -> None:
        callback_id = row["id"]
        # 同一通知只允许一个在途投递任务（扫描与事件入口可能同时命中）
        if any(t.get_name() == f"callback-{callback_id}" for t in self._inflight):
            return
        if row["status"] != "pending":
            return
        task = asyncio.create_task(
            self._deliver_loop(callback_id), name=f"callback-{callback_id}"
        )
        self._inflight.add(task)
        task.add_done_callback(self._inflight.discard)
        task.add_done_callback(self._log_task_exception)

    async def _sweep_loop(self) -> None:
        """周期性兜底：重启续投之外，也能捞起任何意外丢失在途任务的通知。"""
        while True:
            await asyncio.sleep(config.CALLBACK_SWEEP_SECONDS)
            try:
                for row in await self.db.list_pending_callbacks():
                    self._spawn_worker(row)
            except Exception:
                logger.exception("回调兜底扫描异常")

    async def _deliver_loop(self, callback_id: int) -> None:
        assert self._client is not None
        while not self._stopping.is_set():
            row = await self.db.one(
                "SELECT * FROM callbacks WHERE id=?", (callback_id,)
            )
            if row is None or row["status"] != "pending":
                return
            attempts = row["attempts"] + 1
            error = await self._post_once(row)
            now = _now()
            if error is None:
                await self.db.mark_callback_delivered(callback_id, attempts, now)
                logger.info(
                    "构建 %s 终态回调已送达 event_id=%s attempts=%s",
                    row["build_id"], row["event_id"], attempts,
                )
                return
            # 保留 pending 待送状态，记录失败原因，退避后重试
            await self.db.mark_callback_attempt(callback_id, attempts, error, now)
            logger.warning(
                "构建 %s 终态回调第 %s 次投递失败，保留待送: %s",
                row["build_id"], attempts, error,
            )
            delay = min(
                config.CALLBACK_RETRY_BASE_SECONDS
                * config.CALLBACK_RETRY_FACTOR ** max(0, attempts - 1),
                config.CALLBACK_RETRY_MAX_SECONDS,
            )
            # 可被 stop()/新入队取消，不影响库中 pending 状态
            await asyncio.sleep(delay)

    async def _post_once(self, row: Any) -> Optional[str]:
        """单次投递。成功返回 None；任何失败返回错误描述（通知保持 pending）。"""
        assert self._client is not None
        try:
            resp = await self._client.post(
                row["callback_url"],
                content=row["payload"],  # 逐字重发首次落库的载荷
                headers={
                    "Content-Type": "application/json",
                    "Event-Id": row["event_id"],
                    "Idempotency-Key": row["event_id"],
                },
            )
        except httpx.TimeoutException:
            return "接收端响应超时"
        except httpx.TransportError as exc:
            # 连接拒绝、DNS 失败、网络不可达等"暂不可用"场景
            return f"接收端暂不可用: {exc.__class__.__name__}: {exc}"
        if 200 <= resp.status_code < 300:
            return None
        return f"接收端返回非成功状态码: {resp.status_code}"

    @staticmethod
    def _log_task_exception(task: asyncio.Task[Any]) -> None:
        if task.cancelled() or task.exception() is None:
            return
        logger.exception("回调投递任务异常: %s", task.exception())
