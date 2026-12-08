"""``opentraces bucket size`` — bounded size readout (aow-0cp36)."""

from __future__ import annotations

import json

import click

from ._envelope import envelope
from ._help import OpentracesCommand
from ..core.bucket_size import DEFAULT_BUDGET_SECONDS, bucket_size
from ..core.paths import bucket_dir


@click.command("size", cls=OpentracesCommand, hidden=True)
@click.option(
    "--budget-seconds", type=float, default=DEFAULT_BUDGET_SECONDS, show_default=True,
    help="Wall-clock cap for the whole walk (split across top-level dirs).",
)
@click.option("--json", "as_json", is_flag=True, help="Emit structured JSON.")
def bucket_size_cmd(budget_seconds: float, as_json: bool) -> None:
    """Report bucket size with a hard wall-clock deadline.

    Use this instead of ``du`` on the bucket: ``events/`` can hold millions of
    files. A directory whose walk hit the deadline is reported ``partial``
    (counts are a lower bound).
    """
    res = bucket_size(bucket_dir(), budget_seconds)
    if as_json:
        click.echo(json.dumps(envelope("opentraces.bucket.size.v1", **res), indent=2, sort_keys=True))
        return
    for name, d in res["dirs"].items():
        flag = "  (partial: lower bound)" if d["partial"] else ""
        click.echo(f"{name:<14} {d['bytes']:>16,d} B  {d['files']:>10,d} files{flag}")
    click.echo(
        f"total          {res['total_bytes']:>16,d} B  {res['total_files']:>10,d} files"
        f"  in {res['elapsed_seconds']}s"
        + ("  PARTIAL" if res["partial"] else "")
    )
