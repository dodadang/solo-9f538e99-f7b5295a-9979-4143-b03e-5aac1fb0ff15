"""开环压测调度引擎。

核心语义：
- 按固定间隔（1/速率）在持续时间内排出全部计划时刻，后续计划时刻不受发送情况影响（开环）；
- 到点有空位就发；满了按策略 skip（直接漏发）或 wait（在本间隔内等空位，等不到漏发）；
- 发出后在响应时限内未收完响应记超时；HTTP 调用继续，结束才归还名额，迟到的响应仍算超时；
- 成功请求分开记录发前等待（实发时刻-计划时刻）和响应耗时（实发到收完响应）。
"""
from __future__ import annotations

import asyncio
import threading
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import httpx

from .schemas import OnFullPolicy, RunConfig


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _r(value: float | None, ndigits: int = 3) -> float | None:
    return round(value, ndigits) if value is not None else None


class _Accumulator:
    """单个时延指标的增量统计：count / sum / min / max，取值 O(1)。"""

    __slots__ = ("count", "total", "low", "high")

    def __init__(self) -> None:
        self.count = 0
        self.total = 0.0
        self.low = float("inf")
        self.high = 0.0

    def add(self, value: float) -> None:
        self.count += 1
        self.total += value
        if value < self.low:
            self.low = value
        if value > self.high:
            self.high = value

    def snapshot(self) -> dict | None:
        if not self.count:
            return None
        return {
            "count": self.count,
            "min": round(self.low, 3),
            "avg": round(self.total / self.count, 3),
            "max": round(self.high, 3),
        }


class SlotPool:
    """在途名额池。名额只在 HTTP 调用彻底结束时归还。"""

    def __init__(self, capacity: int) -> None:
        self.capacity = capacity
        self.in_use = 0
        self.peak = 0
        self._cond = asyncio.Condition()

    def _take(self) -> int:
        self.in_use += 1
        self.peak = max(self.peak, self.in_use)
        return self.in_use

    def try_acquire_now(self) -> bool:
        """到点立即抢名额：有空位就占，没有就返回 False。"""
        if self.in_use < self.capacity:
            self._take()
            return True
        return False

    async def acquire_within(self, timeout: float) -> bool:
        """在 timeout 秒内等一个空位：等到就占名额，超时返回 False。"""
        if self.try_acquire_now():
            return True
        if timeout <= 0:
            return False
        try:
            async with self._cond:
                await asyncio.wait_for(
                    self._cond.wait_for(lambda: self.in_use < self.capacity),
                    timeout,
                )
                self._take()
                return True
        except asyncio.TimeoutError:
            return False

    async def release(self) -> None:
        async with self._cond:
            self.in_use -= 1
            self._cond.notify()


@dataclass
class HttpOutcome:
    ok: bool
    latency_ms: float
    status_code: int | None = None
    error: str | None = None


@dataclass
class RequestRecord:
    """单次计划请求的记录。"""

    seq: int
    planned_offset: float  # 计划时刻，相对压测起点的秒数
    planned_at: datetime  # 计划时刻（墙钟）
    planned_mono: float  # 计划时刻（单调钟，内部调度用）
    status: str = "pending"  # pending/in_flight/success/timeout/error/missed
    actual_send_offset: float | None = None  # 实发时刻，相对压测起点的秒数
    actual_send_at: datetime | None = None
    wait_before_send_ms: float | None = None  # 发前等待 = 实发时刻 - 计划时刻
    response_latency_ms: float | None = None  # 响应耗时 = 实发到收完响应
    status_code: int | None = None
    error: str | None = None
    # 超时后 HTTP 调用仍在继续，迟到结果只作信息记录，状态保持 timeout
    late_response_received: bool | None = None
    late_response_latency_ms: float | None = None
    late_status_code: int | None = None
    late_error: str | None = None

    def to_dict(self) -> dict:
        return {
            "seq": self.seq,
            "planned_offset_seconds": round(self.planned_offset, 6),
            "planned_at": self.planned_at.isoformat(),
            "status": self.status,
            "actual_send_offset_seconds": _r(self.actual_send_offset, 6),
            "actual_send_at": self.actual_send_at.isoformat() if self.actual_send_at else None,
            "wait_before_send_ms": _r(self.wait_before_send_ms),
            "response_latency_ms": _r(self.response_latency_ms),
            "status_code": self.status_code,
            "error": self.error,
            "late_response_received": self.late_response_received,
            "late_response_latency_ms": _r(self.late_response_latency_ms),
            "late_status_code": self.late_status_code,
            "late_error": self.late_error,
        }


class Run:
    """一次压测：调度循环 + 全部请求记录。

    汇总在发起时就按计划数初始化（未发计划一律计入 pending），之后每次状态
    变更都在 ``_lock`` 内同步更新计数与增量时延统计。读取汇总时在同一把锁下
    取快照，因此计数与时延统计永远取自同一时点，且耗时与明细条数无关。
    """

    def __init__(self, config: RunConfig) -> None:
        self.id = uuid.uuid4().hex[:12]
        self.config = config
        self.interval = 1.0 / config.rate
        self.planned_count = max(1, int(round(config.duration_seconds * config.rate)))
        self.slots = SlotPool(config.max_in_flight)
        self.state = "running"  # running -> finished（全部 HTTP 调用彻底结束后）
        self.created_at = _utcnow()
        self.started_at: datetime | None = None
        self.finished_at: datetime | None = None
        self.scheduler_done = False
        self.records: list[RequestRecord] = []
        # 汇总计数：发起即初始化，尚未到点的计划一律计入 pending
        self._lock = threading.RLock()
        self._counts = {
            "pending": self.planned_count,
            "in_flight": 0,
            "success": 0,
            "timeout": 0,
            "error": 0,
            "missed": 0,
        }
        self._peak_in_flight = 0
        self._latency = _Accumulator()
        self._wait = _Accumulator()
        # 计划时刻在发起时即全部排定，新建回执与明细查询立刻可用；
        # status 均为 pending，起跑时再按实际起点重算墙钟/单调钟时刻。
        self.records = [
            RequestRecord(
                seq=i,
                planned_offset=i * self.interval,
                planned_at=self.created_at + timedelta(seconds=i * self.interval),
                planned_mono=i * self.interval,
            )
            for i in range(self.planned_count)
        ]
        # 硬超时兜底：防止目标永不响应导致名额永不归还
        self.hard_timeout = config.http_timeout_seconds or max(
            30.0, 4.0 * config.response_timeout_seconds
        )
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(self.hard_timeout),
            limits=httpx.Limits(
                max_connections=max(100, config.max_in_flight),
                max_keepalive_connections=max(100, config.max_in_flight),
            ),
        )
        self._task: asyncio.Task | None = None

    def start(self) -> None:
        self._task = asyncio.create_task(self._run())

    def _transition(
        self,
        rec: RequestRecord,
        status: str,
        *,
        latency_ms: float | None = None,
        wait_ms: float | None = None,
    ) -> None:
        """在同一把锁内切换状态并更新计数/时延统计，使汇总内部一致。"""
        with self._lock:
            before = rec.status
            rec.status = status
            self._counts[before] = self._counts.get(before, 0) - 1
            self._counts[status] = self._counts.get(status, 0) + 1
            if latency_ms is not None:
                self._latency.add(latency_ms)
            if wait_ms is not None:
                self._wait.add(wait_ms)

    async def _run(self) -> None:
        loop = asyncio.get_running_loop()
        start_wall = _utcnow()
        start_mono = loop.time()
        # 把发起时排定的相对时刻换成实际起点对应的单调钟/墙钟时刻；
        # 排定数量与计划时刻节奏保持不变（开环）。
        with self._lock:
            self.started_at = start_wall
            self._start_mono = start_mono
            for rec in self.records:
                rec.planned_at = start_wall + timedelta(seconds=rec.planned_offset)
                rec.planned_mono = start_mono + rec.planned_offset
        in_flight: set[asyncio.Task] = set()
        try:
            for rec in self.records:
                # 睡到计划时刻；若已晚点则立即处理，后续计划时刻照旧
                remaining = rec.planned_mono - loop.time()
                if remaining > 0:
                    await asyncio.sleep(remaining)
                if await self._take_slot(rec):
                    task = asyncio.create_task(self._execute(rec))
                    in_flight.add(task)
                    task.add_done_callback(in_flight.discard)
                else:
                    self._transition(rec, "missed")
        finally:
            self.scheduler_done = True
        # 等所有已发请求彻底结束（含超时后仍在进行的 HTTP 调用）
        if in_flight:
            await asyncio.gather(*in_flight, return_exceptions=True)
        with self._lock:
            self.finished_at = _utcnow()
            self.state = "finished"
        await self._client.aclose()

    async def _take_slot(self, rec: RequestRecord) -> bool:
        """到点抢名额：有空位就发；满了按策略跳过或在本间隔内等空位。"""
        acquired = self.slots.try_acquire_now()
        if not acquired and self.config.on_full == OnFullPolicy.wait:
            loop = asyncio.get_running_loop()
            deadline = rec.planned_mono + self.interval  # 只在本间隔内等
            acquired = await self.slots.acquire_within(deadline - loop.time())
        if acquired:
            # 在名额到手时记录在途峰值，避免实发前已有人归还导致低估
            with self._lock:
                if self.slots.in_use > self._peak_in_flight:
                    self._peak_in_flight = self.slots.in_use
        return acquired

    async def _execute(self, rec: RequestRecord) -> None:
        loop = asyncio.get_running_loop()
        send_mono = loop.time()
        send_offset = send_mono - self._start_mono
        wait_ms = max(0.0, (send_mono - rec.planned_mono) * 1000.0)
        with self._lock:
            rec.actual_send_offset = send_offset
            rec.actual_send_at = self.started_at + timedelta(seconds=send_offset)
            rec.wait_before_send_ms = wait_ms
            # 实发即转入 in_flight；发前等待只对真正发出的请求统计
            self._transition(rec, "in_flight", wait_ms=wait_ms)
        http_task = asyncio.create_task(self._do_http())
        done, _ = await asyncio.wait(
            {http_task}, timeout=self.config.response_timeout_seconds
        )
        if http_task in done:
            # 时限内收完响应：只有按时的响应才计入响应耗时，再归还名额
            outcome = http_task.result()
            self._apply(rec, outcome)
            await self.slots.release()
            return
        # 到时未收完：记超时；HTTP 调用继续，结束才归还名额，迟到响应仍算超时
        self._transition(rec, "timeout")
        try:
            outcome = await http_task
            with self._lock:
                rec.late_response_received = outcome.ok
                rec.late_response_latency_ms = outcome.latency_ms
                rec.late_status_code = outcome.status_code
                rec.late_error = outcome.error
        finally:
            await self.slots.release()

    async def _do_http(self) -> HttpOutcome:
        loop = asyncio.get_running_loop()
        t0 = loop.time()
        try:
            resp = await self._client.get(self.config.target_url)
            return HttpOutcome(
                ok=True,
                latency_ms=(loop.time() - t0) * 1000.0,
                status_code=resp.status_code,
            )
        except Exception as exc:  # 连接失败、硬超时等传输层错误
            return HttpOutcome(
                ok=False,
                latency_ms=(loop.time() - t0) * 1000.0,
                error=f"{type(exc).__name__}: {exc}",
            )

    def _apply(self, rec: RequestRecord, outcome: HttpOutcome) -> None:
        with self._lock:
            rec.response_latency_ms = outcome.latency_ms
            if outcome.ok:
                rec.status_code = outcome.status_code
                self._transition(rec, "success", latency_ms=outcome.latency_ms)
            else:
                rec.error = outcome.error
                self._transition(rec, "error")

    def _summary_locked(self) -> tuple[dict, datetime]:
        """调用方需持有 self._lock；在同一时点截取计数与时延统计。"""
        counts = dict(self._counts)
        sent = counts["in_flight"] + counts["success"] + counts["timeout"] + counts["error"]
        sampled_at = _utcnow()
        summary = {
            "planned": self.planned_count,
            "sent": sent,
            "missed": counts["missed"],
            "timeout": counts["timeout"],
            "success": counts["success"],
            "error": counts["error"],
            "in_flight": counts["in_flight"],
            "pending": counts["pending"],
            "peak_in_flight": self._peak_in_flight,
            "response_latency_ms": self._latency.snapshot(),
            "wait_before_send_ms": self._wait.snapshot(),
        }
        return summary, sampled_at

    def summary(self) -> dict:
        """汇总读取 O(1)，耗时与明细条数无关。"""
        with self._lock:
            summary, sampled_at = self._summary_locked()
            summary["sampled_at"] = sampled_at.isoformat()
            return summary

    def _brief_locked(self) -> dict:
        return {
            "id": self.id,
            "state": self.state,
            "created_at": self.created_at.isoformat(),
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "finished_at": self.finished_at.isoformat() if self.finished_at else None,
            "planned_count": self.planned_count,
            "interval_seconds": round(self.interval, 6),
            "hard_timeout_seconds": self.hard_timeout,
            "config": self.config.model_dump(),
        }

    def brief(self) -> dict:
        with self._lock:
            return self._brief_locked()

    def report(self) -> dict:
        # 运行状态、计数与时延统计在同一把锁、同一时点取值
        with self._lock:
            rep = self._brief_locked()
            summary, sampled_at = self._summary_locked()
            summary["sampled_at"] = sampled_at.isoformat()
            rep["summary"] = summary
            rep["sampled_at"] = sampled_at.isoformat()
        return rep
