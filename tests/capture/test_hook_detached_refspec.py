"""aow-qhgai / aow-075ai regressions: detached hook, remote-gated notes refspec."""

from __future__ import annotations

import fcntl
import os
import subprocess
import time
from pathlib import Path

import pytest

from opentraces.capture.git import install as git_hook
from opentraces.capture.git import post_commit


def _sh(cmd, cwd):
    subprocess.check_call(cmd, cwd=str(cwd), stdout=subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL)


def _refspecs(repo: Path) -> list[str]:
    p = subprocess.run(["git", "config", "--get-all", "remote.origin.fetch"],
                       cwd=str(repo), capture_output=True, text=True)
    return [x.strip() for x in p.stdout.splitlines() if x.strip()]


@pytest.fixture
def repo(tmp_path):
    r = tmp_path / "work"
    r.mkdir()
    _sh(["git", "init", "-q", "-b", "main"], r)
    _sh(["git", "config", "user.email", "t@t.t"], r)
    _sh(["git", "config", "user.name", "t"], r)
    (r / "f").write_text("x")
    _sh(["git", "add", "f"], r)
    _sh(["git", "commit", "-qm", "init"], r)
    return r


def _origin(tmp_path: Path, repo: Path, with_notes: bool) -> None:
    o = tmp_path / "origin.git"
    _sh(["git", "init", "-q", "--bare", str(o)], tmp_path)
    _sh(["git", "remote", "add", "origin", str(o)], repo)
    _sh(["git", "push", "-q", "origin", "main"], repo)
    if with_notes:
        _sh(["git", "notes", "--ref", "opentraces", "add", "-m", "n", "HEAD"], repo)
        _sh(["git", "push", "-q", "origin", git_hook.NOTES_REF], repo)


class TestDetachedHook:
    def test_template_detaches_and_exits_zero(self):
        t = git_hook.OWNED_HOOK_TEMPLATE
        assert ") </dev/null >/dev/null 2>&1 &" in t
        assert "trap '' HUP" in t
        assert t.rstrip().endswith("exit 0")
        assert "opentraces _run-post-commit-hook" in t  # PATH fallback kept

    def test_hook_returns_immediately_while_child_hangs(self, repo, tmp_path):
        # Fake python that hangs; hook must still return fast with rc 0.
        fake = tmp_path / "fakepy"
        fake.write_text("#!/bin/sh\nsleep 30\n")
        fake.chmod(0o755)
        hook = tmp_path / "hook.sh"
        hook.write_text(git_hook.OWNED_HOOK_TEMPLATE.format(
            python=str(fake), version="0"))
        hook.chmod(0o755)
        t0 = time.monotonic()
        proc = subprocess.run([str(hook)], cwd=str(repo), timeout=10,
                              capture_output=True)
        assert proc.returncode == 0
        assert time.monotonic() - t0 < 5
        subprocess.run(["pkill", "-f", str(fake)], check=False)

    def test_status_reports_detached_and_install_rewrites_old_hook(self, repo):
        git_hook.install(repo)
        owned = repo / ".git" / "hooks" / git_hook.HOOK_FILENAME
        owned.write_text("#!/usr/bin/env sh\n# opentraces-version: 0.0.1\nexit 0\n")
        assert git_hook.status(repo)["hook_detached"] is False
        git_hook.rerender_owned_hook(repo)
        assert git_hook.status(repo)["hook_detached"] is True


class TestRepoLock:
    def test_second_run_skips_while_lock_held(self, repo):
        held = post_commit._try_repo_lock(repo)
        assert held
        try:
            assert post_commit._try_repo_lock(repo) is None
            post_commit.run_for_repo(repo)  # must return, not block
            log = (repo / ".git" / "opentraces-hook.log").read_text()
            assert "lock_held_skipped" in log
        finally:
            held.close()
        again = post_commit._try_repo_lock(repo)
        assert again
        again.close()


class TestRefspecGatedOnRemote:
    def test_not_added_when_remote_lacks_ref(self, repo, tmp_path):
        _origin(tmp_path, repo, with_notes=False)
        git_hook.install(repo)
        assert git_hook.NOTES_REFSPEC not in _refspecs(repo)
        assert subprocess.run(["git", "fetch", "origin"], cwd=str(repo),
                              capture_output=True).returncode == 0

    def test_added_when_remote_has_ref(self, repo, tmp_path):
        _origin(tmp_path, repo, with_notes=True)
        git_hook.install(repo)
        git_hook.install(repo)
        assert _refspecs(repo).count(git_hook.NOTES_REFSPEC) == 1

    def test_removed_when_remote_lacks_ref(self, repo, tmp_path):
        _origin(tmp_path, repo, with_notes=False)
        _sh(["git", "config", "--add", "remote.origin.fetch", git_hook.NOTES_REFSPEC], repo)
        git_hook.install(repo)
        assert git_hook.NOTES_REFSPEC not in _refspecs(repo)
        assert "+refs/heads/*:refs/remotes/origin/*" in _refspecs(repo)

    def test_network_failure_fails_closed(self, repo):
        _sh(["git", "remote", "add", "origin", "/nonexistent/path.git"], repo)
        git_hook.install(repo)
        assert git_hook.NOTES_REFSPEC not in _refspecs(repo)


class TestLinkedWorktreeLock:
    def test_lock_works_in_linked_worktree(self, repo, tmp_path):
        wt = tmp_path / "linked"
        _sh(["git", "worktree", "add", "-q", str(wt), "-b", "wt"], repo)
        assert (wt / ".git").is_file()
        first = post_commit._try_repo_lock(wt)
        assert first  # real handle, not the unlocked sentinel
        try:
            assert post_commit._try_repo_lock(wt) is None
        finally:
            first.close()
