"""抢占调度器：成组退出决策、计划成本比较、执行与回执对账。

设计要点
========
* 分区不能独立重置：在一台设备上回收任意一个分区都必须整设备重置，
  因此抢占计划的最小粒度是"设备集合"，集合内全部任务一起退出。
* 计划成本显式计入三类时间/期限因素：
    1. 检查点时间（同一设备上的任务串行检查点，设备之间并行，取 max）；
    2. 设备重置窗口（受影响设备并行重置，取最大窗口）；
    3. 回填期限（每个任务有 backfill_deadline，重置完成晚于它即记一次
       超期，并按超期时长加权惩罚）。
* 再加上"暴露的未保存工作量"：检查点成功的任务工作量可恢复，不计损失；
  只有回执丢失、最终确认硬死亡的任务才损失全部进度。
* execute_plan 模拟不可靠回执：丢回执的任务进入 UNKNOWN、分区进入
  QUARANTINED，在 reconcile 之前既不重置也不分配。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from itertools import combinations

from .channels import AckChannel
from .model import (
    AllocationError,
    Device,
    Job,
    PartitionState,
    Plan,
    Shard,
    Task,
    TaskState,
)

# 成本权重：把不同量纲折算为同一标尺。
# 延迟（检查点+重置）权重 1；回填期限超期时长权重 10（错过期限代价高）；
# 未保存工作量权重 20（硬死亡的工作损失是最痛的结果）。
W_LATENCY = 1
W_DEADLINE_OVERRUN = 10
W_DEADLINE_MISS = 50
W_EXPOSED_WORK = 20


@dataclass
class PlanMetrics:
    plan: Plan
    checkpoint_phase: int          # 检查点阶段耗时（设备间取 max）
    reset_phase: int               # 重置阶段耗时（设备间取 max）
    ready_at: int                  # 相对当前时刻，分区全部 FREE 的时刻
    backfill_misses: int           # 回填期限被错过的任务数
    deadline_overrun: int          # 回填期限超期时长之和
    exposed_unsaved_work: float    # 暴露在风险中的未保存工作量
    cost: float                    # 综合成本（越小越好）

    def as_row(self) -> dict[str, object]:
        return {
            "devices": ",".join(self.plan.device_ids),
            "victims": ",".join(sorted(t.task_id for t in self.plan.victims)),
            "checkpoint": self.checkpoint_phase,
            "reset": self.reset_phase,
            "ready_at": self.ready_at,
            "backfill_misses": self.backfill_misses,
            "deadline_overrun": self.deadline_overrun,
            "exposed_work": self.exposed_unsaved_work,
            "cost": round(self.cost, 2),
        }


@dataclass
class ExecutionReport:
    plan: Plan
    ready_at: int
    ack_lost: list[str]                       # 回执丢失的任务
    acked: list[str]                          # 正常回执的任务
    quarantined_partitions: list[str]         # 被隔离、未重置的分区
    lost_work: float                          # 执行当时实际记账的损失
    job_placed: bool
    placement: dict[str, list[str]]           # shard 设备 -> 分区 id
    note: str = ""


class Scheduler:
    def __init__(self, devices: list[Device], now: int = 0) -> None:
        self.devices: dict[str, Device] = {d.device_id: d for d in devices}
        self.tasks: dict[str, Task] = {}
        # 设备 -> 该设备上的任务（保持注册顺序）
        self._device_tasks: dict[str, list[str]] = {
            d.device_id: [] for d in devices
        }
        self.now = now

    # ------------------------------------------------------------------
    # 任务注册 / 查询
    # ------------------------------------------------------------------
    def register_task(self, task: Task, start_index: int) -> None:
        """把任务放置到设备上一段连续 HELD 分区（初始布局）。"""
        if task.task_id in self.tasks:
            raise ValueError(f"任务 {task.task_id} 已存在")
        device = self.devices[task.device_id]
        end = start_index + task.size
        if end > device.capacity:
            raise AllocationError(
                f"设备 {device.device_id} 容量不足，无法注册 {task.task_id}"
            )
        for i in range(start_index, end):
            device.partition(i).mark_held(task.task_id)
        self.tasks[task.task_id] = task
        self._device_tasks[device.device_id].append(task.task_id)

    def tasks_on(self, device_id: str) -> list[Task]:
        return [self.tasks[tid] for tid in self._device_tasks[device_id]]

    def unknown_tasks(self) -> list[Task]:
        return [t for t in self.tasks.values()
                if t.state is TaskState.UNKNOWN]

    def non_free_partitions(self) -> list[str]:
        return [p.partition_id for d in self.devices.values()
                for p in d.partitions if p.state is not PartitionState.FREE]

    # ------------------------------------------------------------------
    # 计划生成与成本比较
    # ------------------------------------------------------------------
    def _feasible(self, device_ids: tuple[str, ...], job: Job) -> bool:
        """设备集合在全部重置后，必须能满足作业每个分片的容量需求。"""
        freeable = {did: self.devices[did].capacity for did in device_ids}
        for shard in job.shards:
            cap = freeable.get(shard.device_id, 0)
            if cap < shard.size:
                return False
        return True

    def build_plans(self, job: Job) -> list[PlanMetrics]:
        """枚举所有可行的设备组合（按集群全部设备取幂集），按成本排序。

        分片所在设备必须在组合内；其它设备可以被额外纳入（对应"宁可多
        重置一台设备"的备选计划），用于和最小计划做工作量损失对比。
        """
        required = {s.device_id for s in job.shards}
        all_devices = sorted(self.devices)
        plans: list[Plan] = []
        for width in range(1, len(all_devices) + 1):
            for combo in combinations(all_devices, width):
                if not required.issubset(combo):
                    continue
                if not self._feasible(combo, job):
                    continue
                victims = [
                    t for did in combo for t in self.tasks_on(did)
                ]
                plans.append(Plan(list(combo), victims))

        measured = [self.plan_metrics(p) for p in plans]
        measured.sort(key=lambda m: (m.cost, m.ready_at,
                                     len(m.plan.victims)))
        return measured

    def select_plan(self, job: Job) -> PlanMetrics:
        """比较全部可行计划，返回综合成本最低的一份。"""
        candidates = self.build_plans(job)
        if not candidates:
            raise AllocationError(
                f"作业 {job.job_id} 无法被任何设备组合满足"
            )
        return candidates[0]

    def plan_metrics(self, plan: Plan) -> PlanMetrics:
        """估算一份计划的全部成本要素（不修改任何状态）。"""
        # 1) 检查点阶段：设备内任务串行 => 每台设备检查点时间求和；
        #    设备之间并行 => 取最大值。
        per_device_cp: dict[str, int] = {}
        for t in plan.victims:
            per_device_cp[t.device_id] = (
                per_device_cp.get(t.device_id, 0) + t.checkpoint_time
            )
        checkpoint_phase = max(per_device_cp.values(), default=0)

        # 2) 重置阶段：并行重置，窗口取最大值。
        reset_phase = max(
            self.devices[did].reset_window for did in plan.device_ids
        )
        ready_at = self.now + checkpoint_phase + reset_phase

        # 3) 回填期限：重置完成时刻晚于任务期限即超期。
        backfill_misses = 0
        deadline_overrun = 0
        for t in plan.victims:
            if t.backfill_deadline is None:
                continue
            if ready_at > t.backfill_deadline:
                backfill_misses += 1
                deadline_overrun += ready_at - t.backfill_deadline

        # 4) 暴露的未保存工作量：计划阶段全部受害者的进度都处于风险中，
        #    执行后只有确认硬死亡的部分才转为实际损失。
        exposed = sum(t.unsaved_work for t in plan.victims)

        cost = (
            W_LATENCY * ready_at
            + W_DEADLINE_OVERRUN * deadline_overrun
            + W_DEADLINE_MISS * backfill_misses
            + W_EXPOSED_WORK * exposed
        )
        return PlanMetrics(
            plan=plan,
            checkpoint_phase=checkpoint_phase,
            reset_phase=reset_phase,
            ready_at=ready_at,
            backfill_misses=backfill_misses,
            deadline_overrun=deadline_overrun,
            exposed_unsaved_work=exposed,
            cost=cost,
        )

    # ------------------------------------------------------------------
    # 计划执行（含不可靠回执）
    # ------------------------------------------------------------------
    def execute_plan(self, plan: Plan,
                     ack_channel: AckChannel | None = None
                     ) -> ExecutionReport:
        """让计划内任务成组退出，重置设备，返回执行报告。

        回执丢失的任务保持 UNKNOWN，其分区保持 QUARANTINED：
        设备重置会跳过这些分区，因此它们绝不会提前变成 FREE。
        """
        if ack_channel is None:
            ack_channel = AckChannel()

        victim_ids = {t.task_id for t in plan.victims}
        acked: list[str] = []
        ack_lost: list[str] = []

        # ---- 阶段一：检查点（设备内串行，设备间并行 => 取 max）----
        cp_phase = 0
        for did in plan.device_ids:
            device_cp = sum(t.checkpoint_time
                            for t in self.tasks_on(did)
                            if t.task_id in victim_ids)
            cp_phase = max(cp_phase, device_cp)
        self.now += cp_phase

        for t in plan.victims:
            t.preempted_at = self.now - cp_phase
            t.state = TaskState.CHECKPOINTING
            device = self.devices[t.device_id]
            if ack_channel.delivers(t.task_id):
                # 检查点落盘且回执到达：任务干净退出
                t.state = TaskState.ACKED
                t.acked_at = self.now
                acked.append(t.task_id)
                for p in device.partitions:
                    if p.task_id == t.task_id:
                        p.state = PartitionState.RELEASING
            else:
                # 回执丢失：任务存亡未知，分区隔离，禁止重置/分配
                t.state = TaskState.UNKNOWN
                ack_lost.append(t.task_id)
                for p in device.partitions:
                    if p.task_id == t.task_id:
                        p.state = PartitionState.QUARANTINED

        # ---- 阶段二：设备重置（并行，取最大窗口）----
        reset_phase = max(
            self.devices[did].reset_window for did in plan.device_ids
        )
        # 先把所有可回收分区标记为 RESETTING，确保重置期间也不可分配
        for did in plan.device_ids:
            device = self.devices[did]
            for p in device.partitions:
                if p.state is PartitionState.RELEASING:
                    p.state = PartitionState.RESETTING
        self.now += reset_phase

        quarantined: list[str] = []
        for did in plan.device_ids:
            device = self.devices[did]
            for p in device.partitions:
                if p.state is PartitionState.RESETTING:
                    p.release_to_free()
                elif p.state is PartitionState.QUARANTINED:
                    quarantined.append(p.partition_id)

        # 执行当时：只有确认硬死亡才记账；UNKNOWN 尚未定论，损失为 0
        lost_work = sum(
            t.unsaved_work for t in plan.victims
            if t.state is TaskState.DEAD
        )
        return ExecutionReport(
            plan=plan,
            ready_at=self.now,
            ack_lost=ack_lost,
            acked=acked,
            quarantined_partitions=sorted(quarantined),
            lost_work=lost_work,
            job_placed=False,
            placement={},
            note=("部分回执丢失，隔离分区未重置" if ack_lost
                  else "全部回执到达，受影响设备已完整重置"),
        )

    # ------------------------------------------------------------------
    # 高优作业分配（gang：所有分片连续就位）
    # ------------------------------------------------------------------
    def allocate_job(self, job: Job) -> ExecutionReport | None:
        placement: dict[str, list[str]] = {}
        for shard in job.shards:
            device = self.devices[shard.device_id]
            start = device.find_contiguous_free(shard.size)
            if start is None:
                # 显式尝试触碰非 FREE 分区会抛 AllocationError；
                # 这里直接判定不满足，由调用方决定等待还是再抢占。
                return None
            ids: list[str] = []
            for i in range(start, start + shard.size):
                p = device.partition(i)
                p.mark_held(job.job_id)   # 非 FREE 会在这里抛异常
                ids.append(p.partition_id)
            shard.assigned = ids
            shard.placed = True
            shard.allocated_at = self.now
            placement[shard.device_id] = ids
        return placement

    # ------------------------------------------------------------------
    # 回执对账：决定隔离分区何时可以回收
    # ------------------------------------------------------------------
    def reconcile(self, task_id: str, *, checkpoint_recovered: bool,
                  reset_now: bool = True) -> tuple[TaskState, float]:
        """对一个 UNKNOWN 任务做后期对账。

        checkpoint_recovered=True  迟到回执：检查点有效，工作量可恢复；
        checkpoint_recovered=False 确认硬死亡：未保存工作量全部计损。
        两种情况下分区都要走完自己的重置窗口才能 FREE —— 绝不提前分配。

        返回 (最终任务状态, 恢复的工作量)。
        """
        t = self.tasks[task_id]
        if t.state is not TaskState.UNKNOWN:
            raise ValueError(
                f"任务 {task_id} 状态为 {t.state.value}，无需对账"
            )
        device = self.devices[t.device_id]
        quarantined = [p for p in device.partitions
                       if p.task_id == task_id
                       and p.state is PartitionState.QUARANTINED]
        if not quarantined:
            raise RuntimeError(
                f"任务 {task_id} 没有处于隔离态的分区，状态不一致"
            )

        if checkpoint_recovered:
            t.state = TaskState.ACKED
            t.acked_at = self.now
            recovered = t.unsaved_work
        else:
            t.state = TaskState.DEAD
            recovered = 0.0

        # 无论检查点是否有效，分区都必须先 RESETTING，走完重置窗口
        for p in quarantined:
            p.state = PartitionState.RESETTING
        if reset_now:
            self.now += device.reset_window
            for p in quarantined:
                p.release_to_free()
        return t.state, recovered
