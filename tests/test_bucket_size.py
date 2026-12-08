"""aow-0cp36: bounded bucket size readout honours its deadline."""

from __future__ import annotations

import json
import time

from click.testing import CliRunner

from opentraces.core import bucket_size as bs


def _mk(tmp_path, n_events=50):
    (tmp_path / "events" / "v1").mkdir(parents=True)
    for i in range(n_events):
        (tmp_path / "events" / "v1" / f"{i}.gz").write_bytes(b"x" * 10)
    (tmp_path / "blobs").mkdir()
    (tmp_path / "blobs" / "a").write_bytes(b"y" * 5)
    (tmp_path / "manifest.json").write_text("{}")


def test_full_walk_counts(tmp_path):
    _mk(tmp_path)
    r = bs.bucket_size(tmp_path, 30)
    assert r["partial"] is False
    assert r["dirs"]["events"]["files"] == 50
    assert r["dirs"]["events"]["bytes"] == 500
    assert r["dirs"]["blobs"]["bytes"] == 5
    assert r["total_files"] == 52


def test_deadline_honoured_and_flagged_partial(tmp_path):
    _mk(tmp_path, n_events=2000)
    t0 = time.monotonic()
    r = bs.bucket_size(tmp_path, 0.0)
    assert time.monotonic() - t0 < 5
    assert r["partial"] is True
    assert r["dirs"]["events"]["files"] < 2000


def test_cli_json(tmp_path, monkeypatch):
    _mk(tmp_path)
    from opentraces.cli import main
    monkeypatch.setattr("opentraces.cli.bucket_size.bucket_dir", lambda: tmp_path)
    res = CliRunner().invoke(main, ["bucket", "size", "--budget-seconds", "5", "--json"])
    assert res.exit_code == 0, res.output
    data = json.loads(res.output)
    assert data["total_files"] == 52 and data["partial"] is False
