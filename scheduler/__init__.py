"""显存分区抢占调度器。

约束（本包的核心前提）：
1. 高优先级作业需要在单设备内拿到一段 **连续** 分区；
2. 分区无法独立重置，回收任何分区都必须做整设备重置（reset window）；
3. 因此在某设备上抢占一个任务，等于让该设备上的所有任务成组退出；
4. 抢占回执可能丢失：回执丢失的分区进入隔离态，在任务存亡确认之前
   既不能重置，也绝不能被提前分配。
"""

from .channels import AckChannel
from .model import (
    Device,
    Job,
    Partition,
    PartitionState,
    Shard,
    Task,
    TaskState,
)
from .scheduler import AllocationError, Plan, PlanMetrics, Scheduler
from .simulation import VirtualClock, run_demo

__all__ = [
    "Device",
    "Job",
    "Partition",
    "PartitionState",
    "Shard",
    "Task",
    "TaskState",
    "AllocationError",
    "Plan",
    "PlanMetrics",
    "Scheduler",
    "AckChannel",
    "VirtualClock",
    "run_demo",
]
