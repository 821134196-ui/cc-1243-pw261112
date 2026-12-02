"""虚拟时钟、不可靠回执通道与可复现的演示场景。"""

from __future__ import annotations

from dataclasses import dataclass, field

from .channels import AckChannel
from .model import (
    AllocationError,
    Device,
    Job,
    PartitionState,
    Shard,
    Task,
)
from .scheduler import ExecutionReport, Scheduler


class VirtualClock:
    """纯计数器式时钟，由调度器显式推进，保证演示与测试可复现。"""

    def __init__(self, start: int = 0) -> None:
        self.t = start

    def advance(self, delta: int) -> int:
        if delta < 0:
            raise ValueError("时钟只能前进")
        self.t += delta
        return self.t


# ----------------------------------------------------------------------
# 演示场景
# ----------------------------------------------------------------------
@dataclass
class DemoResult:
    scheduler: Scheduler
    job: Job
    ranked_plans: list[dict[str, object]]
    chosen: dict[str, object]
    report: ExecutionReport
    reconciliation: list[dict[str, object]] = field(default_factory=list)


def _print_header(title: str) -> None:
    bar = "=" * 72
    print(f"\n{bar}\n{title}\n{bar}")


def _print_plan_table(rows: list[dict[str, object]]) -> None:
    headers = ["devices", "victims", "checkpoint", "reset", "ready_at",
               "backfill_misses", "deadline_overrun", "exposed_work", "cost"]
    widths = {h: max(len(h), *(len(str(r[h])) for r in rows))
              for h in headers}
    line = "  ".join(h.ljust(widths[h]) for h in headers)
    print(line)
    print("-" * len(line))
    for r in rows:
        print("  ".join(str(r[h]).ljust(widths[h]) for h in headers))


def build_demo_scheduler() -> tuple[Scheduler, Job]:
    """构造一个 4 设备集群与一个跨 D1/D2 的高优 gang 作业。

    设备（容量, 重置窗口）：
        D1 (4 分区, 20)   D2 (4 分区, 30)
        D3 (4 分区, 15)   D4 (4 分区, 10)
    任务布局（start_index 为设备内起始分区）：
        D1: alpha [0:2] 检查点 8  期限 60   进度 10
            bravo [2:4] 检查点 12 期限 120  进度 16
        D2: charlie[0:3] 检查点 25 期限 120 进度 30
        D3: delta [0:2] 检查点 5  期限 200  进度 4
        D4: echo  [0:1] 检查点 3  期限 200  进度 2
    高优作业 J*：D1 上要 3 个连续分区，D2 上要 4 个连续分区。
    D1 现有任务合计 4 分区但只有整设备重置后才能凑出连续 3 分区；
    D2 同理必须整设备重置。因此至少有两份候选计划：{D1,D2} 与全量。
    """
    devices = [
        Device("D1", num_partitions=4, reset_window=20),
        Device("D2", num_partitions=4, reset_window=30),
        Device("D3", num_partitions=4, reset_window=15),
        Device("D4", num_partitions=4, reset_window=10),
    ]
    sched = Scheduler(devices, now=0)

    layout = [
        Task("alpha",   "D1", size=2, checkpoint_time=8,
             progress=10, backfill_deadline=60),
        Task("bravo",   "D1", size=2, checkpoint_time=12,
             progress=16, backfill_deadline=120),
        Task("charlie", "D2", size=3, checkpoint_time=25,
             progress=30, backfill_deadline=120),
        Task("delta",   "D3", size=2, checkpoint_time=5,
             progress=4, backfill_deadline=200),
        Task("echo",    "D4", size=1, checkpoint_time=3,
             progress=2, backfill_deadline=200),
    ]
    starts = {"alpha": 0, "bravo": 2, "charlie": 0, "delta": 0, "echo": 0}
    for t in layout:
        sched.register_task(t, starts[t.task_id])

    job = Job(
        job_id="J-star",
        shards=[Shard("D1", size=3), Shard("D2", size=4)],
        hold_estimate=0,
    )
    return sched, job


def run_demo(*, drop_acks: set[str] | None = None,
             verbose: bool = True) -> DemoResult:
    """完整跑一遍：建场景 → 比较两份以上计划 → 执行 → 丢回执 → 对账。"""
    sched, job = build_demo_scheduler()

    # ---- 1. 生成并比较全部可行计划 ----
    ranked = sched.build_plans(job)
    rows = [m.as_row() for m in ranked]
    chosen = ranked[0]
    if verbose:
        _print_header("步骤 1  候选抢占计划比较（成本越低越好）")
        _print_plan_table(rows)
        print(f"\n选中计划: 设备 {chosen.plan.device_ids}，"
              f"受害者 {[t.task_id for t in chosen.plan.victims]}")
        print(f"  检查点阶段={chosen.checkpoint_phase}  "
              f"重置阶段={chosen.reset_phase}  "
              f"分区就绪时刻={chosen.ready_at}")
        print(f"  回填超期任务数={chosen.backfill_misses}  "
              f"超期总时长={chosen.deadline_overrun}  "
              f"暴露未保存工作={chosen.exposed_unsaved_work}")
        if len(ranked) >= 2:
            runner = ranked[1]
            print(f"  对比次优计划: 成本 {chosen.cost:.1f} vs "
                  f"{runner.cost:.1f}，"
                  f"工作量损失暴露 "
                  f"{chosen.exposed_unsaved_work:.0f} vs "
                  f"{runner.exposed_unsaved_work:.0f}")

    # ---- 2. 执行选中计划，通道可注入丢回执 ----
    channel = AckChannel(drop_acks=drop_acks)
    if verbose:
        _print_header("步骤 2  执行跨设备组抢占"
                      + ("（注入回执丢失: "
                         f"{sorted(drop_acks)})" if drop_acks else ""))
    report = sched.execute_plan(chosen.plan, channel)
    if verbose:
        print(f"正常回执: {report.acked}")
        print(f"丢失回执: {report.ack_lost}")
        print(f"隔离分区（未重置、不可分配）: "
              f"{report.quarantined_partitions}")
        print(f"当前虚拟时刻: {report.ready_at}；{report.note}")

    # ---- 3. 高优作业尝试分配 ----
    if verbose:
        _print_header("步骤 3  高优作业 J* 分配（连续性 + 状态机守卫）")
    placement = None
    if not report.ack_lost:
        placement = sched.allocate_job(job)
        if verbose:
            print("全部设备已完整重置，gang 作业一次就位:")
            for did, ids in (placement or {}).items():
                print(f"  {did}: {ids}")
    else:
        # 先证明：隔离分区还在，作业无法完整放置（find_contiguous_free
        # 看不到 FREE 分区，返回 None，而不会偷偷挪用隔离分区）
        blocked = sched.allocate_job(job)
        assert blocked is None, "隔离分区未回收时不应成功分配"
        if verbose:
            print("gang 作业无法完整放置：连续 FREE 分区不足，"
                  "调度器拒绝分配（不会挪用隔离分区）")
        # 再显式触发一次状态机守卫：任何对非 FREE 分区的 mark_held
        # 都必须抛 AllocationError，证明未重置分区不会被提前分配
        guarded = False
        for did in job.devices:
            for p in sched.devices[did].partitions:
                if p.state is not PartitionState.FREE:
                    try:
                        p.mark_held(job.job_id)
                    except AllocationError as exc:
                        guarded = True
                        if verbose:
                            print(f"状态机守卫拒绝分配 {p.partition_id} "
                                  f"({p.state.value}): {exc}")
                    break
            if guarded:
                break
        assert guarded, "非 FREE 分区必须被守卫拦截"
        if verbose:
            print("非 FREE 分区清单:", sched.non_free_partitions())

    # ---- 4. 回执对账 ----
    reconciliation: list[dict[str, object]] = []
    if report.ack_lost:
        if verbose:
            _print_header("步骤 4  迟到回执 / 死亡通知对账")
        # 约定：演示里被丢回执的任务最终都带着有效检查点到达（迟到回执）
        for tid in report.ack_lost:
            before = sched.now
            state, recovered = sched.reconcile(
                tid, checkpoint_recovered=True
            )
            reconciliation.append({
                "task": tid,
                "state": state.value,
                "recovered_work": recovered,
                "reset_done_at": sched.now,
                "reset_window": sched.now - before,
            })
            if verbose:
                print(f"任务 {tid}: 迟到回执确认检查点有效，"
                      f"恢复工作量 {recovered:.0f}；"
                      f"分区走完重置窗口 {sched.now - before}，"
                      f"于 t={sched.now} 变 FREE")
        # 对账完成后再分配
        placement = sched.allocate_job(job)
        if verbose:
            print("\n对账完成后重新分配 J*:")
            for did, ids in (placement or {}).items():
                print(f"  {did}: {ids}")

    report.job_placed = bool(placement)
    report.placement = placement or {}

    if verbose:
        _print_header("最终不变量核对")
        held_by_job = [
            p.partition_id for d in sched.devices.values()
            for p in d.partitions if p.task_id == job.job_id
        ]
        other = [
            p.partition_id for d in sched.devices.values()
            for p in d.partitions
            if p.state is not PartitionState.FREE and p.task_id != job.job_id
        ]
        print(f"J* 持有的分区: {held_by_job}")
        print(f"其它非 FREE 分区（计划外设备，未被触碰）: {other}")
        print(f"作业放置成功: {report.job_placed}")
    return DemoResult(
        scheduler=sched,
        job=job,
        ranked_plans=rows,
        chosen=chosen.as_row(),
        report=report,
        reconciliation=reconciliation,
    )
