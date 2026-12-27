"""Spec 011: the pipeline backs up after a successful load and says so loudly when it can't."""

from __future__ import annotations

import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))

import run_pipeline  # noqa: E402


def test_backup_runs_backup_ps1_on_windows():
    with patch.object(run_pipeline.sys, "platform", "win32"), \
         patch.object(run_pipeline.shutil, "which", return_value="powershell"), \
         patch.object(run_pipeline.subprocess, "run", return_value=MagicMock(returncode=0)) as run:
        run_pipeline._backup_after_load()
    cmd = run.call_args.args[0]
    assert cmd[0] == "powershell" and cmd[-1].endswith("backup.ps1")


def test_backup_failure_prints_a_banner(capsys):
    with patch.object(run_pipeline.sys, "platform", "win32"), \
         patch.object(run_pipeline.shutil, "which", return_value="powershell"), \
         patch.object(run_pipeline.subprocess, "run", return_value=MagicMock(returncode=1)):
        run_pipeline._backup_after_load()
    assert "[BACKUP] FAILED" in capsys.readouterr().out


def test_backup_skipped_outside_windows(capsys):
    with patch.object(run_pipeline.sys, "platform", "linux"), \
         patch.object(run_pipeline.subprocess, "run") as run:
        run_pipeline._backup_after_load()
    run.assert_not_called()
    assert "Skipped" in capsys.readouterr().out
