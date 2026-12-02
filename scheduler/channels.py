"""抢占回执通道（独立模块，避免与 scheduler 循环导入）。"""

from __future__ import annotations


class AckChannel:
    """抢占回执通道。

    默认全部送达；把 task_id 加入丢回执集合后，该任务的下一次回执丢失
    （模拟跨设备组抢占时部分回执不到达），之后可通过迟到回执/死亡通知
    在 Scheduler.reconcile 阶段对账。
    """

    def __init__(self, drop_acks: set[str] | None = None) -> None:
        self._drop_once: set[str] = set(drop_acks or ())
        self.dropped: list[str] = []

    def drop(self, task_id: str) -> None:
        self._drop_once.add(task_id)

    def delivers(self, task_id: str) -> bool:
        if task_id in self._drop_once:
            self._drop_once.discard(task_id)
            self.dropped.append(task_id)
            return False
        return True
