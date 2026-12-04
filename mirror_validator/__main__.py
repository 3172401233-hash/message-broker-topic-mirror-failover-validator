# -*- coding: utf-8 -*-
"""Command line entry point: ``python -m mirror_validator [scenario.json]``.

With no scenario path the built-in simulated leader-switch scenario is used.
The tool is a pure analyzer: it never contacts a real broker and never
mutates any cluster state.
"""

import argparse
import json
import sys
from typing import List, Optional

from .engine import validate_dict
from .model import load_scenario_file
from .render import render_text, render_json
from .scenarios import demo_scenario


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m mirror_validator",
        description="验证模拟 topic mirror 的 offset 映射、leader epoch、"
                    "复制进度、checkpoint 与切换事件，输出可见范围、恢复点、"
                    "offset 错位、重复消费与恢复顺序。所有数据均为模拟。",
    )
    parser.add_argument(
        "scenario",
        nargs="?",
        help="场景 JSON 文件路径；省略时运行内置的 leader 切换模拟场景",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="输出结构化 JSON 报告（默认输出中文文本报告）",
    )
    parser.add_argument(
        "--out",
        help="将 JSON 报告写入指定文件（同时仍打印到标准输出）",
    )
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.scenario:
        data = load_scenario_file(args.scenario)
    else:
        data = demo_scenario()

    report = validate_dict(data)
    report_text = render_json(report) if args.json else render_text(report)

    if args.out:
        with open(args.out, "w", encoding="utf-8") as handle:
            handle.write(render_json(report))

    sys.stdout.write(report_text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
