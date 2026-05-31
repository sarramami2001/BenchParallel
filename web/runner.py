"""Runner: invokes pipeline binaries, parses JSON, computes speedup/efficiency."""
from __future__ import annotations
import json
import shlex
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BIN  = ROOT / "bin"
DATA = ROOT / "data"

PIPELINE_VARIANTS = {
    "seq_pipeline":        {"label": "Sequential (baseline)",    "ipc": "none",      "sync": "—"},
    "thr_pipeline":        {"label": "Threads (pthreads)",       "ipc": "mutex+cond", "sync": "Prod/Cons + Barber + Philosophes"},
    "proc_pipe_pipeline":  {"label": "Processes + Pipe",         "ipc": "pipe",       "sync": "Prod/Cons + Barber"},
    "proc_shm_pipeline":   {"label": "Processes + SHM",          "ipc": "shm+sem",    "sync": "Prod/Cons + Barber + Philosophes"},
    "proc_mq_pipeline":    {"label": "Processes + MQueue",       "ipc": "mqueue",     "sync": "Prod/Cons + Barber"},
}


def list_data_files() -> list[str]:
    if not DATA.exists():
        return []
    return sorted(p.name for p in DATA.iterdir() if p.is_file() and p.suffix == ".log")


def _validate_workers(n: int) -> int:
    n = int(n)
    if n < 1 or n > 64:
        raise ValueError("workers must be in [1, 64]")
    return n


def run_pipeline(variant: str, file_names: list[str], workers: int,
                 chunk_size: int = 4 * 1024 * 1024, timeout: int = 300) -> dict:
    if variant not in PIPELINE_VARIANTS:
        raise ValueError(f"unknown variant: {variant}")
    binary = BIN / variant
    if not binary.exists():
        raise FileNotFoundError(f"missing binary {binary} — run `make`")

    w = _validate_workers(workers)

    # Build command with all files
    cmd = [str(binary)]
    for fname in file_names:
        if "/" in fname or "\\" in fname or ".." in fname:
            raise ValueError(f"invalid file name: {fname}")
        p = DATA / fname
        if not p.is_file():
            raise FileNotFoundError(f"file not found: {fname}")
        cmd.append(str(p))
    cmd += ["--workers", str(w), "--chunk-size", str(chunk_size)]

    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    out = (proc.stdout or "").strip().splitlines()
    if proc.returncode != 0 or not out:
        return {"error": True,
                "cmd": " ".join(shlex.quote(c) for c in cmd),
                "returncode": proc.returncode,
                "stderr": proc.stderr[-2000:]}
    try:
        data = json.loads(out[-1])
    except json.JSONDecodeError:
        return {"error": True, "stderr": "invalid JSON", "stdout": out[-1]}
    data["cmd"] = " ".join(shlex.quote(c) for c in cmd)
    data["label"] = PIPELINE_VARIANTS[variant]["label"]
    data["ipc"] = PIPELINE_VARIANTS[variant]["ipc"]
    data["sync_patterns"] = PIPELINE_VARIANTS[variant]["sync"]
    return data


def run_bench(file_names: list[str], workers: int, variants: list[str],
              chunk_size: int = 4 * 1024 * 1024) -> dict:
    """Run sequential baseline + requested variants, compute speedups."""
    results = []
    baseline = None
    ordered = ["seq_pipeline"] + [x for x in variants if x != "seq_pipeline"]

    for v in ordered:
        w = 1 if v == "seq_pipeline" else workers
        r = run_pipeline(v, file_names, w, chunk_size)
        if "error" not in r:
            if v == "seq_pipeline":
                baseline = r["elapsed_ms"]
            elif baseline and baseline > 0:
                r["speedup"]    = round(baseline / r["elapsed_ms"], 3)
                r["efficiency"] = round((baseline / r["elapsed_ms"]) / workers, 3)
        results.append(r)

    return {"files": file_names, "workers": workers, "results": results}
