"""调度器单元测试（仅依赖标准库 unittest）。

运行：
    python -m unittest discover -s tests -v
"""

import unittest

from scheduler.model import (
    AllocationError,
    Device,
    Job,
    PartitionState,
    Shard,
    Task,
    TaskState,
)
from scheduler.scheduler import Scheduler
from scheduler.simulation import AckChannel, build_demo_scheduler, run_demo


def make_scheduler() -> Scheduler:
    devices = [
        Device("D1", num_partitions=4, reset_window=20),
        Device("D2", num_partitions=4, reset_window=30),
        Device("D3", num_partitions=4, reset_window=15),
        Device("D4", num_partitions=4, reset_window=10),
    ]
    sched = Scheduler(devices, now=0)
    layout = [
        Task("alpha",   "D1", 2, checkpoint_time=8,
             progress=10, backfill_deadline=60),
        Task("bravo",   "D1", 2, checkpoint_time=12,
             progress=16, backfill_deadline=120),
        Task("charlie", "D2", 3, checkpoint_time=25,
             progress=30, backfill_deadline=120),
        Task("delta",   "D3", 2, checkpoint_time=5,
             progress=4, backfill_deadline=200),
        Task("echo",    "D4", 1, checkpoint_time=3,
             progress=2, backfill_deadline=200),
    ]
    starts = {"alpha": 0, "bravo": 2, "charlie": 0,
              "delta": 0, "echo": 0}
    for t in layout:
        sched.register_task(t, starts[t.task_id])
    return sched


def gang_job() -> Job:
    return Job("J-star", [Shard("D1", 3), Shard("D2", 4)])


class ContiguityTests(unittest.TestCase):
    def test_fragmented_free_space_cannot_satisfy_contiguous_request(self):
        # D1: alpha 占 [0:2]、bravo 占 [2:4]，中间没有任何空洞；
        # 即便释放一个单分区也凑不出连续 3 分区。
        sched = make_scheduler()
        d1 = sched.devices["D1"]
        self.assertIsNone(d1.find_contiguous_free(3))

        # 人为制造 1 个空洞：仍然不满足
        d1.partition(0).release_to_free()
        self.assertIsNone(d1.find_contiguous_free(3))

        # 全部释放后才有连续 4 分区
        for p in d1.partitions:
            p.release_to_free()
        self.assertEqual(d1.find_contiguous_free(3), 0)

    def test_only_free_partitions_are_allocatable(self):
        d1 = Device("D1", 2, reset_window=10)
        d1.partition(0).mark_held("t1")
        self.assertFalse(d1.partition(0).state.allocatable)
        self.assertTrue(d1.partition(1).state.allocatable)
        with self.assertRaises(AllocationError):
            d1.partition(0).mark_held("t2")


class GangExitTests(unittest.TestCase):
    def test_preempting_one_task_evicts_whole_device(self):
        sched = make_scheduler()
        job = gang_job()
        chosen = sched.select_plan(job)
        # 任何可行计划都必须包含 D1 与 D2（作业两个分片的所在设备）
        self.assertEqual(set(chosen.plan.device_ids), {"D1", "D2"})
        victims = {t.task_id for t in chosen.plan.victims}
        # D1 上的两个任务必须成组退出，不能只驱逐 alpha
        self.assertEqual(victims, {"alpha", "bravo", "charlie"})
        # 无关设备 D3/D4 不在最小计划内
        self.assertNotIn("delta", victims)
        self.assertNotIn("echo", victims)

    def test_all_feasible_plans_are_device_supersets(self):
        sched = make_scheduler()
        plans = sched.build_plans(gang_job())
        # 可行计划：{D1,D2}、{D1,D2,D3}、{D1,D2,D4}、{D1,D2,D3,D4}
        self.assertEqual(len(plans), 4)
        for m in plans:
            self.assertTrue({"D1", "D2"}.issubset(set(m.plan.device_ids)))


class CostModelTests(unittest.TestCase):
    def test_checkpoint_serial_on_device_parallel_across_devices(self):
        sched = make_scheduler()
        chosen = sched.select_plan(gang_job())
        # D1 检查点串行: alpha 8 + bravo 12 = 20；D2: charlie 25
        # 设备间并行取 max => 25
        self.assertEqual(chosen.checkpoint_phase, 25)
        # 重置窗口取 max(D1=20, D2=30) => 30
        self.assertEqual(chosen.reset_phase, 30)
        self.assertEqual(chosen.ready_at, 25 + 30)

    def test_backfill_deadline_penalty_accounted(self):
        sched = make_scheduler()
        chosen = sched.select_plan(gang_job())
        # ready_at=55：alpha 期限 60 未超期；bravo/charlie 期限 120 未超期
        self.assertEqual(chosen.backfill_misses, 0)

        # 把 alpha 的期限收紧到 40：55 > 40，超期 15
        sched.tasks["alpha"].backfill_deadline = 40
        tight = sched.select_plan(gang_job())
        self.assertEqual(tight.backfill_misses, 1)
        self.assertEqual(tight.deadline_overrun, 15)

    def test_exposed_unsaved_work_is_summed_for_planning(self):
        sched = make_scheduler()
        chosen = sched.select_plan(gang_job())
        # 计划阶段：alpha 10 + bravo 16 + charlie 30 = 56 暴露在风险中
        self.assertEqual(chosen.exposed_unsaved_work, 56.0)

    def test_plan_ranking_prefers_lower_total_cost(self):
        sched = make_scheduler()
        plans = sched.build_plans(gang_job())
        costs = [m.cost for m in plans]
        self.assertEqual(costs, sorted(costs))
        # 最小计划 {D1,D2} 受害者最少、暴露工作量最少，应为最优
        self.assertEqual(set(plans[0].plan.device_ids), {"D1", "D2"})
        # 全量计划把 delta/echo 的工作也暴露出去，成本严格更高
        full = next(m for m in plans
                    if set(m.plan.device_ids) == {"D1", "D2", "D3", "D4"})
        self.assertGreater(full.cost, plans[0].cost)
        self.assertEqual(full.exposed_unsaved_work, 62.0)


class PlanComparisonTests(unittest.TestCase):
    def test_two_plans_lost_work_comparison(self):
        """直接比较两份计划损失的工作量（用户要求的对比口径）。"""
        sched = make_scheduler()
        plans = sched.build_plans(gang_job())
        minimal = plans[0]
        full = next(m for m in plans if len(m.plan.device_ids) == 4)

        # 工作量损失口径：检查点成功即可恢复，所以"预期损失"为 0；
        # 但最小计划把 56 单位工作暴露在风险中，全量计划暴露 62。
        self.assertLess(minimal.exposed_unsaved_work,
                        full.exposed_unsaved_work)
        # 综合成本同样严格占优
        self.assertLess(minimal.cost, full.cost)

    def test_expensive_device_reset_window_changes_ranking(self):
        # 把 D2 重置窗口拉大：所有计划都含 D2，差异体现在超集计划上；
        # 再给 D3 一个极紧期限，使包含 D3 的计划吃到期限惩罚
        sched = make_scheduler()
        sched.tasks["delta"].backfill_deadline = 10
        plans = sched.build_plans(gang_job())
        with_d3 = next(m for m in plans if "D3" in m.plan.device_ids)
        without_d3 = next(m for m in plans
                          if "D3" not in m.plan.device_ids)
        self.assertGreater(with_d3.cost, without_d3.cost)
        self.assertGreaterEqual(with_d3.backfill_misses, 1)


class AckLossTests(unittest.TestCase):
    def test_partial_ack_loss_quarantines_partitions(self):
        sched = make_scheduler()
        chosen = sched.select_plan(gang_job())
        report = sched.execute_plan(
            chosen.plan, AckChannel(drop_acks={"alpha", "charlie"})
        )
        self.assertEqual(sorted(report.ack_lost), ["alpha", "charlie"])
        self.assertEqual(report.acked, ["bravo"])

        # alpha 的两个分区 + charlie 的三个分区被隔离
        self.assertEqual(len(report.quarantined_partitions), 5)
        for pid in report.quarantined_partitions:
            p = next(p for d in sched.devices.values()
                     for p in d.partitions if p.partition_id == pid)
            self.assertIs(p.state, PartitionState.QUARANTINED)
            self.assertFalse(p.state.allocatable)

        # UNKNOWN 任务尚未定论，执行当时不记实际损失
        self.assertEqual(report.lost_work, 0.0)
        self.assertEqual(sched.tasks["alpha"].state, TaskState.UNKNOWN)

    def test_unreset_partitions_are_never_allocated_early(self):
        """核心不变量：未重置分区不会被提前分配。"""
        sched = make_scheduler()
        chosen = sched.select_plan(gang_job())
        sched.execute_plan(
            chosen.plan, AckChannel(drop_acks={"alpha", "charlie"})
        )

        # 1) gang 作业无法放置（连续 FREE 不足），返回 None 而非挪用
        self.assertIsNone(sched.allocate_job(gang_job()))

        # 2) 任何对非 FREE 分区的直接 mark_held 都被守卫拒绝
        for d in sched.devices.values():
            for p in d.partitions:
                if p.state is not PartitionState.FREE:
                    with self.assertRaises(AllocationError):
                        p.mark_held("intruder")

        # 3) RESETTING 中途也不可分配（手动卡住一个分区验证）
        victim = next(p for d in sched.devices.values()
                      for p in d.partitions
                      if p.state is PartitionState.QUARANTINED)
        victim.state = PartitionState.RESETTING
        with self.assertRaises(AllocationError):
            victim.mark_held("intruder")

    def test_reconcile_late_ack_recovers_work_then_resets(self):
        sched = make_scheduler()
        chosen = sched.select_plan(gang_job())
        report = sched.execute_plan(
            chosen.plan, AckChannel(drop_acks={"alpha"})
        )
        ready = report.ready_at
        before = sched.now

        # 对账前 alpha 的分区仍然隔离
        self.assertTrue(
            any(p.state is PartitionState.QUARANTINED
                for p in sched.devices["D1"].partitions)
        )
        state, recovered = sched.reconcile(
            "alpha", checkpoint_recovered=True
        )
        self.assertIs(state, TaskState.ACKED)
        self.assertEqual(recovered, 10.0)
        # 分区走完 D1 的完整重置窗口（20）才 FREE
        self.assertEqual(sched.now - before, 20)
        self.assertGreater(sched.now, ready)
        for p in sched.devices["D1"].partitions:
            if p.task_id == "alpha":
                self.assertIs(p.state, PartitionState.FREE)

    def test_reconcile_dead_task_books_full_lost_work(self):
        sched = make_scheduler()
        chosen = sched.select_plan(gang_job())
        sched.execute_plan(
            chosen.plan, AckChannel(drop_acks={"charlie"})
        )
        state, recovered = sched.reconcile(
            "charlie", checkpoint_recovered=False
        )
        self.assertIs(state, TaskState.DEAD)
        self.assertEqual(recovered, 0.0)
        # 硬死亡：30 单位未保存工作全部损失；分区仍须重置后才 FREE
        self.assertEqual(sched.tasks["charlie"].unsaved_work, 30.0)
        for p in sched.devices["D2"].partitions:
            if p.task_id == "charlie":
                self.assertIs(p.state, PartitionState.FREE)

    def test_job_placed_only_after_reconciliation(self):
        sched = make_scheduler()
        chosen = sched.select_plan(gang_job())
        sched.execute_plan(
            chosen.plan, AckChannel(drop_acks={"alpha", "charlie"})
        )
        self.assertIsNone(sched.allocate_job(gang_job()))

        for tid in ("alpha", "charlie"):
            sched.reconcile(tid, checkpoint_recovered=True)

        placement = sched.allocate_job(gang_job())
        self.assertIsNotNone(placement)
        self.assertEqual(len(placement["D1"]), 3)
        self.assertEqual(len(placement["D2"]), 4)
        # 分到的每个分区都确实是 FREE->HELD 且连续
        for did, ids in placement.items():
            indexes = sorted(
                p.index for p in sched.devices[did].partitions
                if p.partition_id in ids
            )
            self.assertEqual(indexes, list(range(indexes[0],
                                                  indexes[0] + len(indexes))))

    def test_reconcile_requires_unknown_task(self):
        sched = make_scheduler()
        chosen = sched.select_plan(gang_job())
        sched.execute_plan(chosen.plan)  # 全部正常回执
        with self.assertRaises(ValueError):
            sched.reconcile("alpha", checkpoint_recovered=True)


class CleanExecutionTests(unittest.TestCase):
    def test_full_reset_makes_all_partitions_free(self):
        sched = make_scheduler()
        chosen = sched.select_plan(gang_job())
        report = sched.execute_plan(chosen.plan)
        self.assertEqual(report.ack_lost, [])
        for did in ("D1", "D2"):
            self.assertTrue(all(
                p.state is PartitionState.FREE
                for p in sched.devices[did].partitions
            ))
        placement = sched.allocate_job(gang_job())
        self.assertIsNotNone(placement)

    def test_unrelated_device_untouched(self):
        sched = make_scheduler()
        chosen = sched.select_plan(gang_job())
        sched.execute_plan(chosen.plan)
        # D3/D4 不在计划内：任务继续 RUNNING，分区保持 HELD
        self.assertIs(sched.tasks["delta"].state, TaskState.RUNNING)
        self.assertTrue(all(
            p.state is PartitionState.HELD
            for p in sched.devices["D3"].partitions if p.task_id
        ))


class DemoEndToEndTests(unittest.TestCase):
    def test_demo_clean_run_is_deterministic(self):
        r1 = run_demo(drop_acks=None, verbose=False)
        r2 = run_demo(drop_acks=None, verbose=False)
        self.assertEqual(r1.ranked_plans, r2.ranked_plans)
        self.assertTrue(r1.report.job_placed)
        self.assertEqual(r1.report.ack_lost, [])

    def test_demo_flaky_run_quarantines_and_recovers(self):
        result = run_demo(drop_acks={"alpha", "charlie"}, verbose=False)
        self.assertEqual(sorted(result.report.ack_lost),
                         ["alpha", "charlie"])
        self.assertTrue(result.report.job_placed)
        self.assertEqual(len(result.reconciliation), 2)
        # 迟到回执：全部工作恢复，最终没有硬死亡任务
        self.assertEqual(
            sum(item["recovered_work"] for item in result.reconciliation),
            40.0,
        )
        # 最终 D1/D2 上的非 FREE 分区都属于已放置的 J*；
        # D3/D4 不在计划内，delta/echo 的 HELD 分区保持不变
        for did in ("D1", "D2"):
            for p in result.scheduler.devices[did].partitions:
                if p.state is not PartitionState.FREE:
                    self.assertEqual(p.task_id, "J-star")
                    self.assertIs(p.state, PartitionState.HELD)


if __name__ == "__main__":
    unittest.main()
