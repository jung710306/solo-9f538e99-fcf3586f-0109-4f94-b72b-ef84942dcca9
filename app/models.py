"""请求/响应模型与 DAG 校验。"""
from __future__ import annotations

from typing import Annotated, Optional

from pydantic import BaseModel, Field, field_validator

from . import config

# 步骤与构建的状态机
# pending 未启动 / running 运行中 / cleaning_up 主进程已退出，正在清空进程组
# succeeded / failed / skipped / cancelled / interrupted 均为终态
STEP_TERMINAL = {"succeeded", "failed", "skipped", "cancelled", "interrupted"}
BUILD_TERMINAL = {"succeeded", "failed", "cancelled", "interrupted"}

# 取消/超时后清理时采用的终态
CANCEL_TERMINAL = "cancelled"
TIMEOUT_TERMINAL = "failed"

# 回调投递状态：待送 / 已送达（接收端 2xx 并已落回执）
CALLBACK_PENDING = "pending"
CALLBACK_DELIVERED = "delivered"


class StepIn(BaseModel):
    id: Annotated[str, Field(min_length=1, max_length=128)]
    command: Annotated[str, Field(min_length=1, max_length=8192)]
    depends_on: list[str] = Field(default_factory=list)
    timeout_seconds: Annotated[float, Field(gt=0, le=config.TIMEOUT_CAP_SECONDS)]

    @field_validator("id", "command")
    @classmethod
    def _no_surrounding_whitespace(cls, v: str) -> str:
        if v != v.strip():
            raise ValueError("字符串首尾不允许空白字符")
        return v

    @field_validator("depends_on")
    @classmethod
    def _unique_deps(cls, v: list[str]) -> list[str]:
        if len(v) != len(set(v)):
            raise ValueError("依赖列表存在重复")
        return v


class BuildCreate(BaseModel):
    name: Annotated[str, Field(min_length=1, max_length=128)]
    steps: Annotated[list[StepIn], Field(min_length=1, max_length=config.MAX_STEPS)]
    # 可选：构建真正结束（步骤进程清空、终态确认）后接收通知的烧录服务地址
    callback_url: Annotated[
        Optional[str],
        Field(default=None, max_length=2048, description="终态回调地址，仅允许 http/https"),
    ] = None

    @field_validator("callback_url")
    @classmethod
    def _valid_callback_url(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return None
        v = v.strip()
        if not v:
            return None
        # 轻量校验，拒绝 file://、gopher:// 等非 HTTP(S) 目标，避免 SSRF 到本地协议
        lowered = v.lower()
        if not (lowered.startswith("http://") or lowered.startswith("https://")):
            raise ValueError("callback_url 仅允许 http:// 或 https:// 地址")
        host_part = lowered.split("://", 1)[1]
        if not host_part or host_part.startswith("/"):
            raise ValueError("callback_url 缺少主机名")
        return v


class StepOut(BaseModel):
    id: str
    command: str
    depends_on: list[str]
    timeout_seconds: float
    status: str
    exit_code: Optional[int]
    detail: Optional[str]
    started_at: Optional[str]
    finished_at: Optional[str]


class CallbackOut(BaseModel):
    """终态通知投递状态，构建查询中可见；投递失败不影响构建本身的结论。"""
    url: str
    event_id: str
    status: str  # pending（待送/重试中） | delivered（已送达并记下回执）
    attempts: int
    last_error: Optional[str]
    last_attempt_at: Optional[str]
    delivered_at: Optional[str]


class BuildOut(BaseModel):
    id: int
    name: str
    status: str
    cancel_requested: bool
    created_at: str
    started_at: Optional[str]
    finished_at: Optional[str]
    detail: Optional[str]
    steps: list[StepOut]
    # 未指定回调地址的构建该字段为 None
    callback: Optional[CallbackOut] = None


class LogOut(BaseModel):
    build_id: int
    step_id: str
    status: str
    truncated: bool
    content: str


class CancelOut(BaseModel):
    id: int
    status: str
    cancel_requested: bool
    detail: str


def validate_dag(steps: list[StepIn]) -> None:
    """结构之外的 DAG 语义校验：重复 id、悬空依赖、自依赖、有环。"""
    ids = [s.id for s in steps]
    duplicates = {i for i in ids if ids.count(i) > 1}
    if duplicates:
        raise ValueError(f"步骤 id 重复: {sorted(duplicates)}")

    id_set = set(ids)
    for step in steps:
        for dep in step.depends_on:
            if dep == step.id:
                raise ValueError(f"步骤 {step.id} 不能依赖自身")
            if dep not in id_set:
                raise ValueError(f"步骤 {step.id} 依赖了不存在的步骤 {dep}")

    # Kahn 拓扑排序检测有向环
    indegree = {s.id: len(set(s.depends_on)) for s in steps}
    adjacency: dict[str, list[str]] = {s.id: [] for s in steps}
    for step in steps:
        for dep in step.depends_on:
            adjacency[dep].append(step.id)

    ready = [sid for sid, deg in indegree.items() if deg == 0]
    visited = 0
    while ready:
        current = ready.pop()
        visited += 1
        for nxt in adjacency[current]:
            indegree[nxt] -= 1
            if indegree[nxt] == 0:
                ready.append(nxt)
    if visited != len(steps):
        raise ValueError("DAG 存在循环依赖")
