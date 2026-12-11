#!/usr/bin/env python3
"""多船并发报价压测入口（纯标准库）。

用法（在仓库根目录）：

    PYTHONPATH=src python3 scripts/fleet_stress.py --ships 12 --segments 4 --per-segment 40
    PYTHONPATH=src python3 scripts/fleet_stress.py --enforce   # 未过 2x 闸门则退出码 1

输出 JSON 报告：并发分船落账+出榜相对同负载串行整批的耗时比、峰值内存比、
端到端（含一次整批结算）耗时比，以及最终排序/权重等价结论。
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

# 允许直接以脚本方式运行：把 src 加入导入路径。
SRC = Path(__file__).resolve().parents[1] / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from winchrope_rec.fleet_quote.bench import FleetConcurrencyBench  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description="多船并发报价 vs 串行整批 2x 压测闸门")
    parser.add_argument("--ships", type=int, default=8)
    parser.add_argument("--segments", type=int, default=4, help="每船分段数")
    parser.add_argument("--per-segment", type=int, default=32, help="每分段报价条数")
    parser.add_argument("--slice-size", type=int, default=8)
    parser.add_argument("--repeats", type=int, default=3, help="墙钟计时取最优的重复次数")
    parser.add_argument("--enforce", action="store_true", help="闸门未通过时以退出码 1 结束")
    args = parser.parse_args()

    report = FleetConcurrencyBench().run(
        ships=args.ships,
        segments_per_ship=args.segments,
        offers_per_segment=args.per_segment,
        slice_size=args.slice_size,
        timing_repeats=args.repeats,
    )
    payload = report.to_dict()
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    if args.enforce and not report.within_two_x:
        print(
            f"[fleet-stress] GATE FAILED: time_ratio={report.intake_boards_ratio:.3f} "
            f"memory_ratio={report.memory_ratio:.3f} equivalent={payload['equivalence']['equivalent']}",
            file=sys.stderr,
        )
        return 1
    print(
        f"[fleet-stress] PASS: intake_boards_time_ratio={report.intake_boards_ratio:.3f} "
        f"e2e_time_ratio={report.end_to_end_ratio:.3f} "
        f"peak_memory_ratio={report.memory_ratio:.3f} (limit 2.0), "
        f"equivalent={payload['equivalence']['equivalent']}",
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
