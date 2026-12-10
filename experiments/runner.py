"""
experiments/runner.py [共同工具]
满足作业硬要求三（可追溯）：
每次运行一个实验，自动把以下 4 个文件写入 evidence/<exp_id>/：
  - command.txt   : 本次复现命令
  - timestamp.txt : 运行时间与耗时
  - output.log    : 终端原始输出
  - result.json   : 结构化实验数据（报告里的数字直接从这里取）
"""

import io
import json
import sys
import time
from contextlib import redirect_stdout
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict

PROJECT_ROOT = Path(__file__).resolve().parent.parent
EVIDENCE_ROOT = PROJECT_ROOT / "evidence"


def run_and_record(
    exp_id: str,
    command_hint: str,
    exp_func: Callable[[], Dict[str, Any]],
) -> Dict[str, Any]:
    """运行实验函数，同时在终端打印并自动将完整证据归档到 evidence/<exp_id>/"""
    out_dir = EVIDENCE_ROOT / exp_id
    out_dir.mkdir(parents=True, exist_ok=True)

    buf = io.StringIO()
    start_ts = datetime.now().isoformat(timespec="seconds")
    t0 = time.perf_counter()

    # 既捕获日志又实时打印到屏幕
    class _Tee(io.TextIOBase):
        def write(self, s: str) -> int:
            sys.__stdout__.write(s)
            buf.write(s)
            return len(s)

        def flush(self) -> None:
            sys.__stdout__.flush()

    with redirect_stdout(_Tee()):
        result = exp_func()

    elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)

    (out_dir / "command.txt").write_text(command_hint + "\n", encoding="utf-8")
    (out_dir / "timestamp.txt").write_text(
        f"started_at: {start_ts}\nelapsed_ms: {elapsed_ms}\n", encoding="utf-8"
    )
    (out_dir / "output.log").write_text(buf.getvalue(), encoding="utf-8")
    (out_dir / "result.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(f"[evidence saved] {out_dir}")
    return result
