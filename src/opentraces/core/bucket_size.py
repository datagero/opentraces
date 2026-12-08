"""Bounded bucket size readout (aow-0cp36).

``du -s`` over ``~/.opentraces/bucket/events`` ran for hours because the events
mirror is a flat directory of millions of immutable batch files. This walks
with a wall-clock deadline and reports what it counted, flagging
``partial: true`` when the deadline hit. Never follows symlinks, never
sorts or materialises a directory listing (``os.scandir`` streaming).
"""

from __future__ import annotations

import os
import time
from pathlib import Path
from typing import Any

DEFAULT_BUDGET_SECONDS = 20.0
_CHECK_EVERY = 256  # entries between clock reads


def measure_tree(root: Path, deadline: float) -> dict[str, Any]:
    """Walk ``root`` until ``deadline`` (``time.monotonic()`` value)."""
    files = 0
    nbytes = 0
    dirs = 0
    partial = False
    seen = 0
    stack = [str(root)]
    while stack and not partial:
        cur = stack.pop()
        dirs += 1
        try:
            it = os.scandir(cur)
        except OSError:
            continue
        with it:
            for entry in it:
                seen += 1
                if seen % _CHECK_EVERY == 0 and time.monotonic() >= deadline:
                    partial = True
                    break
                try:
                    if entry.is_symlink():
                        continue
                    if entry.is_dir(follow_symlinks=False):
                        stack.append(entry.path)
                    else:
                        files += 1
                        nbytes += entry.stat(follow_symlinks=False).st_size
                except OSError:
                    continue
    if stack:
        partial = True
    return {"bytes": nbytes, "files": files, "dirs": dirs, "partial": partial}


def bucket_size(
    bucket_root: Path, budget_seconds: float = DEFAULT_BUDGET_SECONDS
) -> dict[str, Any]:
    """Per-top-level-dir bounded size. The budget is split evenly across the
    remaining entries so one huge dir cannot starve the rest."""
    budget = max(float(budget_seconds), 0.0)
    start = time.monotonic()
    try:
        tops = sorted(p for p in bucket_root.iterdir())
    except OSError:
        tops = []
    out: dict[str, Any] = {}
    total_bytes = total_files = 0
    partial = False
    for i, top in enumerate(tops):
        remaining = budget - (time.monotonic() - start)
        share = max(remaining, 0.0) / (len(tops) - i)
        deadline = time.monotonic() + share
        try:
            is_dir = top.is_dir() and not top.is_symlink()
        except OSError:
            continue
        if is_dir:
            res = measure_tree(top, deadline)
        else:
            try:
                size = top.lstat().st_size
            except OSError:
                continue
            res = {"bytes": size, "files": 1, "dirs": 0, "partial": False}
        out[top.name] = res
        total_bytes += res["bytes"]
        total_files += res["files"]
        partial = partial or res["partial"]
    return {
        "bucket_root": str(bucket_root),
        "budget_seconds": budget,
        "elapsed_seconds": round(time.monotonic() - start, 3),
        "partial": partial,
        "total_bytes": total_bytes,
        "total_files": total_files,
        "dirs": out,
    }
