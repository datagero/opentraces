"""Install / remove / verify the opentraces git post-commit hook.

Minimal installer that doesn't depend on plan 042's unified installer
framework: just writes a small .git/hooks/opentraces-post-commit
script owned by us and chains it from .git/hooks/post-commit via a
fenced block we can detect and remove cleanly.

Plan 041 R21.
"""

from __future__ import annotations

import os
import shutil
import stat
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

from ...core.integration_versions import (
    current_cli_version,
    extract_version_stamp,
    version_drift,
)
from ...enrichment.git.notes_store import NOTES_REF
from .._base import HookInstallResult
from .._interpreter import stable_interpreter

HOOK_FILENAME = "opentraces-post-commit"
CHAIN_BEGIN = "# >>> opentraces post-commit chain >>>"
CHAIN_END = "# <<< opentraces post-commit chain <<<"
NOTES_REFSPEC = f"+{NOTES_REF}:{NOTES_REF}"

# The shim runs inside git's post-commit environment, which strips PATH
# down to a minimal set. A bare `opentraces` call resolves to nothing in
# that env, so the hook silently no-ops for every commit. Pin the python
# interpreter that installed opentraces and invoke via `-m opentraces`
# so the hook keeps working regardless of the shell's PATH.
OWNED_HOOK_TEMPLATE = """\
#!/usr/bin/env sh
# Installed by opentraces. Plan 041. Safe to delete.
# opentraces-version: {version}
# opentraces-hook-mode: detached
# Runs the post-commit correlator and appends notes on refs/notes/opentraces.
# Never blocks git commit: the correlator runs DETACHED (background, stdio on
# /dev/null, SIGHUP ignored) and this shim exits 0 immediately.
set +e
repo_dir="$(pwd)"
(
  trap '' HUP
  "{python}" -m opentraces _run-post-commit-hook "$repo_dir" \
    || opentraces _run-post-commit-hook "$repo_dir" \
    || true
) </dev/null >/dev/null 2>&1 &
exit 0
"""


def _owned_hook_content() -> str:
    """Render the shim with the current Python interpreter path baked in."""
    python = stable_interpreter(sys.executable or shutil.which("python3") or "python3")
    return OWNED_HOOK_TEMPLATE.format(python=python, version=current_cli_version())


# Back-compat for any caller that imported the constant directly.
OWNED_HOOK_CONTENT = _owned_hook_content()


def _git_dir(repo: Path) -> Path | None:
    try:
        out = subprocess.check_output(
            ["git", "rev-parse", "--git-dir"],
            cwd=str(repo), text=True,
            stderr=subprocess.DEVNULL, timeout=5,
        ).strip()
    except Exception:
        return None
    p = Path(out)
    if not p.is_absolute():
        p = (repo / p).resolve()
    return p


def _chmod_x(path: Path) -> None:
    st = path.stat().st_mode
    path.chmod(st | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


REMOTE_PROBE_TIMEOUT_S = 10


def _remote_has_notes_ref(repo: Path) -> bool | None:
    """True/False if origin answers whether it carries the notes ref; None on
    any failure (no origin, network, timeout) so callers fail closed."""
    try:
        proc = subprocess.run(
            ["git", "ls-remote", "origin", NOTES_REF],
            cwd=str(repo), capture_output=True, text=True,
            timeout=REMOTE_PROBE_TIMEOUT_S,
            env={**os.environ, "GIT_TERMINAL_PROMPT": "0"},
        )
    except Exception:
        return None
    if proc.returncode != 0:
        return None
    return any(ln.strip() for ln in (proc.stdout or "").splitlines())


def _ensure_notes_refspec(repo: Path) -> None:
    """Keep the notes fetch refspec consistent with origin.

    Only add ``+refs/notes/opentraces:...`` when origin actually carries the
    ref (a refspec for a missing remote ref makes every bare ``git fetch
    origin`` fail rc=128, aow-075ai). Remote lacks the ref -> remove any
    existing entry; remote unreachable -> never add (fail closed), leave any
    existing entry alone. When present, converge to exactly one entry
    (also collapses legacy duplicates from pre-#59 installs)."""
    try:
        proc = subprocess.run(
            ["git", "config", "--get-all", "remote.origin.fetch"],
            cwd=str(repo), capture_output=True, text=True, timeout=5,
        )
        existing = [ln.strip() for ln in (proc.stdout or "").splitlines() if ln.strip()]
        count = existing.count(NOTES_REFSPEC)
        has_ref = _remote_has_notes_ref(repo)
        if has_ref is None:
            return
        if has_ref is False:
            if count:
                subprocess.check_call(
                    ["git", "config", "--fixed-value", "--unset-all",
                     "remote.origin.fetch", NOTES_REFSPEC],
                    cwd=str(repo), stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
            return
        if count == 1:
            return
        if count == 0:
            subprocess.check_call(
                ["git", "config", "--add", "remote.origin.fetch", NOTES_REFSPEC],
                cwd=str(repo), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
        else:
            subprocess.check_call(
                ["git", "config", "--fixed-value", "--replace-all",
                 "remote.origin.fetch", NOTES_REFSPEC, NOTES_REFSPEC],
                cwd=str(repo), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
    except Exception:
        pass  # no origin remote / read failure is fine, matches existing behavior


def install(repo: Path) -> bool:
    """Install the opentraces post-commit hook + notes refspec.

    Returns True on success. Idempotent: re-installing does not
    duplicate the chain block.
    """
    gdir = _git_dir(repo)
    if gdir is None:
        return False
    hooks_dir = gdir / "hooks"
    hooks_dir.mkdir(parents=True, exist_ok=True)

    owned = hooks_dir / HOOK_FILENAME
    owned.write_text(_owned_hook_content())
    _chmod_x(owned)

    pc = hooks_dir / "post-commit"
    chain_block = (
        f"{CHAIN_BEGIN}\n"
        f'"$(dirname "$0")"/{HOOK_FILENAME} "$@"\n'
        f"{CHAIN_END}\n"
    )
    if pc.exists():
        existing = pc.read_text()
        if CHAIN_BEGIN in existing:
            # already installed
            pass
        else:
            new = existing.rstrip("\n") + "\n\n" + chain_block
            pc.write_text(new)
    else:
        pc.write_text("#!/usr/bin/env sh\n\n" + chain_block)
    _chmod_x(pc)

    # Fetch refspec: ensure notes come along on `git fetch`.
    _ensure_notes_refspec(repo)
    return True


def _owned_hook_candidates(repo: Path) -> list[Path]:
    """Possible locations of the owned post-commit shim for ``repo``."""
    candidates: list[Path] = []
    gdir = _git_dir(repo)
    if gdir is not None:
        candidates.append(gdir / "hooks" / HOOK_FILENAME)
    candidates.append(Path(repo) / ".git" / "hooks" / HOOK_FILENAME)
    # de-dup preserving order
    seen: set[str] = set()
    out: list[Path] = []
    for c in candidates:
        key = str(c)
        if key not in seen:
            seen.add(key)
            out.append(c)
    return out


def owned_hook_path(repo: Path) -> Path | None:
    """Return the EXISTING owned-hook path for ``repo``, or None."""
    for owned in _owned_hook_candidates(repo):
        if owned.is_file():
            return owned
    return None


def rerender_owned_hook(repo: Path) -> Path | None:
    """Re-render the owned post-commit shim IN PLACE (issue #99 runtime switch).

    Rewrites ONLY the existing ``opentraces-post-commit`` file with the current
    ``_owned_hook_content()`` — so an active ``selected_interpreter`` selection
    repoints the baked interpreter. Unlike ``install()`` this does NOT require a
    fully-initialised git repo and never touches the post-commit chain block or
    the notes refspec (both interpreter-independent and already present when the
    integration is installed). Returns the path, or None if no owned hook
    exists. Never raises on a missing repo.
    """
    owned = owned_hook_path(repo)
    if owned is None:
        return None
    owned.write_text(_owned_hook_content())
    _chmod_x(owned)
    return owned


def remove(repo: Path) -> bool:
    """Remove the opentraces hook and chain block. Idempotent."""
    gdir = _git_dir(repo)
    if gdir is None:
        return False
    hooks_dir = gdir / "hooks"
    owned = hooks_dir / HOOK_FILENAME
    if owned.exists():
        owned.unlink()
    pc = hooks_dir / "post-commit"
    if pc.exists():
        text = pc.read_text()
        if CHAIN_BEGIN in text and CHAIN_END in text:
            start = text.index(CHAIN_BEGIN)
            end = text.index(CHAIN_END) + len(CHAIN_END)
            cleaned = (text[:start].rstrip() + text[end:].lstrip()).strip()
            if cleaned and cleaned != "#!/usr/bin/env sh":
                pc.write_text(cleaned + "\n")
            else:
                pc.unlink()
    # Remove the notes refspec entry if it exists.
    try:
        subprocess.check_call(
            ["git", "config", "--unset-all", "remote.origin.fetch", NOTES_REFSPEC],
            cwd=str(repo),
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
    except Exception:
        pass
    return True


def status(repo: Path) -> dict:
    """Return a dict describing installation state."""
    gdir = _git_dir(repo)
    if gdir is None:
        return {"installer": "git", "installed": False, "reason": "not a git repo"}
    hooks_dir = gdir / "hooks"
    owned = hooks_dir / HOOK_FILENAME
    pc = hooks_dir / "post-commit"
    has_owned = owned.exists()
    hook_text = ""
    if has_owned:
        try:
            hook_text = owned.read_text()
        except OSError:
            hook_text = ""
    has_chain = pc.exists() and CHAIN_BEGIN in pc.read_text()
    deployed_version = extract_version_stamp(hook_text)
    drift = version_drift(deployed_version) if has_owned and has_chain else []
    detached = "opentraces-hook-mode: detached" in hook_text
    return {
        "installer": "git",
        "installed": has_owned and has_chain,
        "owned_hook_present": has_owned,
        "chain_present": has_chain,
        "hook_dir": str(hooks_dir),
        "deployed_version": deployed_version,
        "cli_version": current_cli_version(),
        "drift": drift,
        "hook_detached": detached,
    }


@dataclass
class GitHookInstaller:
    """HookInstaller protocol adapter for git post-commit."""

    installer_name: str = "git"
    repo: Path | None = None

    def _target(self) -> Path:
        return self.repo or Path.cwd()

    def plan(self) -> list[dict]:
        gdir = _git_dir(self._target())
        hook_dir = str(gdir / "hooks") if gdir else "<no-git-repo>"
        return [
            {
                "event": "post-commit",
                "source": "<generated>",
                "dest": f"{hook_dir}/{HOOK_FILENAME}",
            }
        ]

    def install(self) -> HookInstallResult:
        ok = install(self._target())
        st = status(self._target())
        return HookInstallResult(
            ok=ok,
            installed={"post-commit": st.get("hook_dir", "")} if ok else {},
            added=["post-commit"] if ok and st.get("installed") else [],
            notes=[] if ok else ["not a git repo or insufficient permissions"],
        )

    def remove(self) -> HookInstallResult:
        ok = remove(self._target())
        return HookInstallResult(ok=ok, removed=["post-commit"] if ok else [])

    def status(self) -> dict:
        return status(self._target())
