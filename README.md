# 显存分区抢占调度器

高优先级作业需要在单设备内拿到一段**连续**显存分区，但分区无法独立
重置——回收任意一个分区都必须做整设备重置。本调度器决定哪些任务必须
**成组退出**，并在选择抢占范围时显式计入：

1. **检查点时间**：同一设备上的任务串行检查点（耗时求和），设备之间
   并行（取最大值）；
2. **设备重置窗口**：受影响设备并行重置，取最大窗口；
3. **回填期限**：每个受害者带 `backfill_deadline`，分区就绪时刻晚于
   期限即记一次超期，并按超期时长加权惩罚。

此外还计入**暴露的未保存工作量**：计划阶段所有受害者的进度都处于风险
中；执行后只有确认硬死亡（检查点无效）的任务才把进度转为实际损失。

## 目录结构

```
scheduler/
  model.py       领域模型：Device / Partition / Task / Job / Plan + 状态机
  channels.py    AckChannel：可注入丢回执的不可靠回执通道
  scheduler.py   计划枚举、成本模型、执行、gang 分配与回执对账
  simulation.py  虚拟时钟与可复现演示场景
tests/
  test_scheduler.py  20 个 unittest 用例，仅依赖标准库
```

## 分区状态机（核心不变量）

```
HELD ──preempt──▶ RELEASING ──重置完成──▶ FREE
  │                  │
  └──回执丢失────────┴──▶ QUARANTINED ──对账──▶ RESETTING ──▶ FREE
```

**只有 `FREE` 分区可分配。** `Partition.mark_held` 对任何非 FREE 分区
直接抛 `AllocationError`，因此回执丢失的隔离分区、重置中途的分区都
不可能被提前分配。

## 计划成本

```
cost = 1  × 就绪时刻
     + 10 × 回填超期总时长
     + 50 × 回填超期任务数
     + 20 × 暴露的未保存工作量
```

权重定义在 `scheduler/scheduler.py` 顶部，可按集群策略调整。

## 运行

```bash
python3 -m unittest discover -s tests -v   # 测试
python3 -m scheduler                       # 正常回执演示
python3 -m scheduler --flaky               # 跨设备组抢占 + 部分回执丢失
python3 -m scheduler --flaky --drop alpha  # 指定丢回执的任务
```

## flaky 场景验证了什么

在跨 D1/D2 的 gang 抢占中注入 alpha、charlie 两个任务的回执丢失：

- 两任务进入 `UNKNOWN`，其 5 个分区进入 `QUARANTINED`，不参与设备
  重置，gang 作业分配被拒绝（连续 FREE 不足 + 状态机守卫双重拦截）；
- 迟到回执到达后走 `reconcile`：检查点有效则工作量全额恢复，无效
  （硬死亡）则全部进度计损；无论哪种，分区都必须走完本设备的完整
  重置窗口才变 FREE；
- 对账完成后作业才一次性放置，且每个分片占用的分区严格连续。
