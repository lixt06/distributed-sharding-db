"""归档成功与失败实验：命令、stdout/stderr、结果、时间及可追溯环境信息。"""

import hashlib
import io
import json
import os
import platform
import shutil
import subprocess
import sys
import time
import traceback
from contextlib import redirect_stdout, redirect_stderr
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict

PROJECT_ROOT = Path(__file__).resolve().parent.parent
EVIDENCE_ROOT = PROJECT_ROOT / "evidence"


def _environment():
    sources = {str(p.relative_to(PROJECT_ROOT)).replace(chr(92), "/"):
               hashlib.sha256(p.read_bytes()).hexdigest()
               for p in sorted(PROJECT_ROOT.rglob("*.py")) if ".git" not in p.parts}
    git_commit = None
    git = shutil.which("git")
    if git:
        try:
            git_commit = subprocess.check_output(
                [git, "-C", str(PROJECT_ROOT), "rev-parse", "HEAD"],
                stderr=subprocess.DEVNULL, text=True, timeout=5).strip()
        except (OSError, subprocess.SubprocessError):
            pass
    return {"python": sys.version, "platform": platform.platform(),
            "machine": platform.machine(), "processor": platform.processor(),
            "logical_cpus": os.cpu_count(), "seed": 42, "git_commit": git_commit,
            "source_sha256": sources,
            "model": "single process, in-memory shards, simulated transferred rows; no persistence"}


def run_and_record(exp_id: str, command_hint: str,
                   exp_func: Callable[[], Dict[str, Any]]) -> Dict[str, Any]:
    out_dir = EVIDENCE_ROOT / exp_id
    out_dir.mkdir(parents=True, exist_ok=True)
    buf = io.StringIO()
    start_ts = datetime.now().astimezone().isoformat(timespec="seconds")
    t0 = time.perf_counter()
    original_stdout, original_stderr = sys.stdout, sys.stderr

    class Tee(io.TextIOBase):
        def __init__(self, target):
            self.target = target

        def write(self, s):
            self.target.write(s)
            buf.write(s)
            return len(s)

        def flush(self):
            self.target.flush()

    error = None
    with redirect_stdout(Tee(original_stdout)), redirect_stderr(Tee(original_stderr)):
        try:
            result = exp_func()
            if result.get("passed") is not True:
                raise RuntimeError(f"{exp_id} 未通过预先定义的实验判据")
        except Exception as exc:
            error = exc
            # 判定 FAIL 时保留原始观测数据；异常前没有结果时单独记录错误。
            if "result" not in locals():
                result = {"exp_id": exp_id, "passed": False}
            result.update(passed=False, error_type=type(exc).__name__, error=str(exc))
            traceback.print_exc()
    elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)
    meta = _environment()
    meta.update(exp_id=exp_id, started_at=start_ts, elapsed_ms=elapsed_ms,
                command=command_hint, invocation=[sys.executable] + sys.argv,
                passed=result["passed"])
    (out_dir / "command.txt").write_text(command_hint + "\n", encoding="utf-8")
    (out_dir / "timestamp.txt").write_text(
        f"started_at: {start_ts}\nelapsed_ms: {elapsed_ms}\n", encoding="utf-8")
    (out_dir / "output.log").write_text(buf.getvalue(), encoding="utf-8")
    (out_dir / "result.json").write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    (out_dir / "meta.json").write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")
    (out_dir / "meta.txt").write_text(
        "\n".join(f"{key}: {value}" for key, value in meta.items() if key != "source_sha256") + "\n",
        encoding="utf-8")
    print(f"[evidence saved] {out_dir}")
    if error is not None:
        raise error
    return result
