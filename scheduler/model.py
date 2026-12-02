"""领域模型：设备、分区、任务、作业。

时间统一使用虚拟时间单位（可理解为毫秒），全程不接触真实时钟，
保证计划比较与测试完全可复现。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class PartitionState(Enum):
    """分区状态机：

    HELD ──preempt──▶ RELEASING ──reset 完成──▶ FREE
      │                   │
      └──ack 丢失─────────┴──▶ QUARANTINED ──确认/重置──▶ RESETTING ──▶ FREE
    HELD/RELEASING/QUARANTINED/RESETTING 均不可分配，只有 FREE 可以。
    """

    HELD = "HELD"
    RELEASING = "RELEASING"
    QUARANTINED = "QUARANTINED"
    RESETTING = "RESETTING"
    FREE = "FREE"

    @property
    def allocatable(self) -> bool:
        return self is PartitionState.FREE


class TaskState(Enum):
    RUNNING = "RUNNING"
    CHECKPOINTING = "CHECKPOINTING"
    ACKED = "ACKED"          # 检查点完成且回执到达，任务已退出
    UNKNOWN = "UNKNOWN"      # 已发抢占，但回执丢失，存亡未知
    DEAD = "DEAD"            # 确认死亡（无有效检查点，工作量全损）
    BACKFILLED = "BACKFILLED"


@dataclass
class Task:
    """运行在单个设备上的任务（gang 作业的一个分片也是一个 Task）。"""

    task_id: str
    device_id: str
    size: int                      # 占用的连续分区数
    checkpoint_time: int           # 检查点所需时间
    progress: float = 0.0          # 已完成的工作量（任意标量单位）
    backfill_deadline: int | None = None   # 回填期限（相对 0 时刻）
    state: TaskState = TaskState.RUNNING
    # 被抢占的时刻，用于计算"回填等待"与期限超期
    preempted_at: int | None = None
    acked_at: int | None = None

    @property
    def unsaved_work(self) -> float:
        """没有检查点兜底时，一旦硬死亡会损失的工作量。"""
        return float(self.progress)


@dataclass
class Partition:
    """单块显存分区。分区不能独立重置。"""

    partition_id: str
    device_id: str
    index: int                      # 设备内序号，连续性按 index 判定
    size: int = 1
    state: PartitionState = PartitionState.FREE
    task_id: str | None = None

    def mark_held(self, task_id: str) -> None:
        if self.state is not PartitionState.FREE:
            raise AllocationError(
                f"分区 {self.partition_id} 状态为 {self.state.value}，"
                "不是 FREE，禁止提前分配"
            )
        self.state = PartitionState.HELD
        self.task_id = task_id

    def release_to_free(self) -> None:
        self.state = PartitionState.FREE
        self.task_id = None


class AllocationError(RuntimeError):
    """违反分区状态机的分配（典型场景：提前分配未重置分区）。"""


class Device:
    """一台设备，持有有序分区列表与一个设备级重置窗口。"""

    def __init__(self, device_id: str, num_partitions: int,
                 reset_window: int) -> None:
        self.device_id = device_id
        self.reset_window = reset_window
        self.partitions: list[Partition] = [
            Partition(f"{device_id}-p{i}", device_id, i)
            for i in range(num_partitions)
        ]

    @property
    def capacity(self) -> int:
        return len(self.partitions)

    def partition(self, index: int) -> Partition:
        return self.partitions[index]

    def states(self) -> list[PartitionState]:
        return [p.state for p in self.partitions]

    def find_contiguous_free(self, size: int) -> int | None:
        """返回一段长度为 size 的连续 FREE 分区起点；不存在返回 None。"""
        if size <= 0:
            raise ValueError("申请分区数必须为正")
        run = 0
        for i, p in enumerate(self.partitions):
            if p.state is PartitionState.FREE:
                run += 1
                if run == size:
                    return i - size + 1
            else:
                run = 0
        return None

    def has_non_free_partition(self) -> bool:
        return any(p.state is not PartitionState.FREE for p in self.partitions)


@dataclass
class Shard:
    """高优作业在一台设备上的一个分片：需要 size 个连续分区。"""

    device_id: str
    size: int
    assigned: list[str] = field(default_factory=list)   # 分到的分区 id
    placed: bool = False
    allocated_at: int | None = None


@dataclass
class Plan:
    """一份抢占计划：重置哪些设备，哪些任务成组退出。"""

    device_ids: list[str]
    victims: list[Task]


@dataclass
class Job:
    """高优先级作业。跨设备分片即 gang 作业：所有分片都就位才能运行。"""

    job_id: str
    shards: list[Shard]
    # 作业愿意等待的最晚时刻；抢占计划的"完工时刻"超过它会产生等待惩罚
    hold_estimate: int = 0

    @property
    def devices(self) -> list[str]:
        return [s.device_id for s in self.shards]

    @property
    def placed(self) -> bool:
        return all(s.placed for s in self.shards)


class AllocationError(RuntimeError):
    """违反分区状态机的分配（典型场景：提前分配未重置分区）。"""
