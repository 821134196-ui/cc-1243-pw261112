"""命令行入口：

    python -m scheduler              # 正常回执场景
    python -m scheduler --flaky      # 跨设备组抢占 + 部分回执丢失
"""

from __future__ import annotations

import argparse

from .simulation import run_demo


def main() -> None:
    parser = argparse.ArgumentParser(description="显存分区抢占调度器演示")
    parser.add_argument(
        "--flaky",
        action="store_true",
        help="注入部分抢占回执丢失，验证隔离分区不会被提前分配",
    )
    parser.add_argument(
        "--drop",
        nargs="*",
        default=None,
        metavar="TASK_ID",
        help="显式指定丢回执的任务（默认 flaky 场景丢 alpha/charlie）",
    )
    args = parser.parse_args()

    drops: set[str] | None = None
    if args.flaky:
        drops = set(args.drop) if args.drop is not None else {"alpha", "charlie"}

    result = run_demo(drop_acks=drops)
    print()  # 收尾空行，便于终端阅读


if __name__ == "__main__":
    main()
