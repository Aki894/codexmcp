from datetime import datetime
import json
import os
from pathlib import Path
import signal
import subprocess
import tomllib
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from codexmcp import cli, codex_launcher, server, win_job
from codexmcp.watchdog import TaskWatchdog, WatchdogConfig
from codexmcp.win_job import JobActivitySample, ManagedSubprocess


class SampledProcess(ManagedSubprocess):
    def __init__(self):
        # Exercise platform logic without starting a real process on the host.
        self._child_created = False
        self.args = ["codex"]
        self.pid = 42
        self.returncode = None
        self._job = None
        self._final_activity = None
        self._tree_lock = win_job.threading.Lock()
        self.poll = Mock(return_value=None)
        self.wait = Mock()


def test_linux_group_activity(monkeypatch, tmp_path):
    monkeypatch.setattr(win_job, "_WINDOWS", False)
    monkeypatch.setattr(win_job.sys, "platform", "linux")
    monkeypatch.setattr(win_job, "_PROC", tmp_path)
    monkeypatch.setattr(win_job.os, "sysconf", lambda key: {"SC_CLK_TCK": 100}[key], raising=False)

    def write_proc(pid, group, user, kernel, read, written, state="S"):
        directory = tmp_path / str(pid)
        directory.mkdir()
        (directory / "stat").write_text(
            f"{pid} (name with ) and spaces) {state} 7 {group} {group} 0 -1 0 0 0 0 0 {user} {kernel}",
            encoding="ascii",
        )
        (directory / "io").write_text(
            f"rchar: 1000\nread_bytes: {read}\nwrite_bytes: {written}\n", encoding="ascii",
        )

    write_proc(42, 42, 30, 5, 4096, 8192)
    write_proc(43, 42, 15, 10, 512, 1024)
    write_proc(44, 44, 500, 500, 10000, 10000)
    write_proc(45, 42, 300, 300, 10000, 10000, state="Z")
    (tmp_path / "46").mkdir()  # Exited while proc was being enumerated.
    process = SampledProcess()
    assert process.sample_activity() == JobActivitySample(2, 4_500_000, 1_500_000, 4608, 9216)

    (tmp_path / "43" / "io").unlink()
    assert process.sample_activity() == JobActivitySample(
        2, 4_500_000, 1_500_000, 4096, 8192, has_activity_counters=False,
    )


@pytest.mark.parametrize("platform", ["darwin", "freebsd"])
def test_ps_group_activity(monkeypatch, platform):
    monkeypatch.setattr(win_job, "_WINDOWS", False)
    monkeypatch.setattr(win_job.sys, "platform", platform)
    run = Mock(return_value=SimpleNamespace(stdout=(
        "  42  01:02.03\n 42\t01:02:03\n 42  2-03:04:05.6\n 7  50:50\n"
    )))
    monkeypatch.setattr(win_job.subprocess, "run", run)
    expected = (62 + 3723 + 2 * 86400 + 3 * 3600 + 4 * 60 + 5) * 10_000_000 + 6_300_000
    assert SampledProcess().sample_activity() == JobActivitySample(3, expected)
    assert run.call_args.args == (["ps", "-A", "-o", "pgid=,time="],)
    assert run.call_args.kwargs["timeout"] == 2

    run.return_value.stdout = "42 invalid\n"
    assert SampledProcess().sample_activity() == JobActivitySample(1, has_activity_counters=False)


@pytest.mark.parametrize("platform", ["linux", "darwin"])
@pytest.mark.parametrize("group_error", [PermissionError, ProcessLookupError])
def test_posix_sampling_fallback(monkeypatch, tmp_path, platform, group_error):
    monkeypatch.setattr(win_job, "_WINDOWS", False)
    monkeypatch.setattr(win_job.sys, "platform", platform)
    monkeypatch.setattr(win_job, "_PROC", tmp_path / "unavailable")
    monkeypatch.setattr(win_job.subprocess, "run", Mock(side_effect=subprocess.TimeoutExpired("ps", 2)))
    killpg = Mock(side_effect=group_error)
    monkeypatch.setattr(win_job.os, "killpg", killpg, raising=False)

    assert SampledProcess().sample_activity() == JobActivitySample(
        int(group_error is PermissionError), has_activity_counters=False,
    )
    killpg.assert_called_once_with(42, 0)


def test_windows_sample_without_job(monkeypatch):
    monkeypatch.setattr(win_job, "_WINDOWS", True)
    process = SampledProcess()
    assert process.sample_activity() == JobActivitySample(1, has_activity_counters=False)
    process.poll.return_value = 0
    assert process.sample_activity() == JobActivitySample(0, has_activity_counters=False)


@pytest.mark.parametrize("signal_error", [None, ProcessLookupError, PermissionError])
def test_posix_kill_tree_signals_then_reaps(monkeypatch, signal_error):
    monkeypatch.setattr(win_job, "_WINDOWS", False)
    monkeypatch.setattr(signal, "SIGKILL", 9, raising=False)
    process = SampledProcess()
    calls = Mock()
    calls.killpg.side_effect = signal_error
    calls.wait.side_effect = subprocess.TimeoutExpired("codex", 0.5)
    monkeypatch.setattr(win_job.os, "killpg", calls.killpg, raising=False)
    monkeypatch.setattr(win_job.time, "sleep", calls.sleep)
    process.wait = calls.wait
    process._sample_activity = Mock(return_value=JobActivitySample(0))

    assert process.kill_tree(wait_drain_sec=0) == 0
    assert [(call[0], call.args, call.kwargs) for call in calls.mock_calls] == [
        ("killpg", (42, signal.SIGTERM), {}),
        *([("sleep", (0.2,), {})] if signal_error is None else []),
        ("killpg", (42, signal.SIGKILL), {}),
        ("wait", (), {"timeout": 0.5}),
    ]
    assert process.kill_tree() == 0
    process.wait.assert_called_once()


@pytest.mark.parametrize("missing", [None, JobActivitySample(1, has_activity_counters=False)])
def test_watchdog_resets_idle_timer_when_activity_is_unavailable(missing):
    watchdog = TaskWatchdog(
        WatchdogConfig(active_cmd_idle_cpu_abort_sec=10, active_cmd_hard_cap_sec=90), started_at=0,
    )
    watchdog.on_json_event({
        "type": "item.started", "item": {"type": "command_execution", "id": "command"},
    }, 0)
    sample = JobActivitySample(1)
    for now, snapshot in [(1, sample), (2, sample), (20, missing), (40, sample), (41, sample), (49, sample)]:
        assert not watchdog.on_tick(now, snapshot, None).should_abort
    assert "CPU or I/O" in watchdog.on_tick(50, sample, None).reason


def test_watchdog_retains_hard_cap_without_counters():
    watchdog = TaskWatchdog(WatchdogConfig(active_cmd_hard_cap_sec=30), started_at=0)
    watchdog.on_json_event({
        "type": "item.started", "item": {"type": "command_execution", "id": "command"},
    }, 0)
    sample = JobActivitySample(1, has_activity_counters=False)
    assert not watchdog.on_tick(29, sample, None).should_abort
    assert watchdog.on_tick(30, sample, None).should_abort


def _executable(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.touch()
    path.chmod(0o755)
    return path


def test_posix_codex_overrides_and_path_precedence(monkeypatch, tmp_path):
    monkeypatch.setattr(codex_launcher, "_WINDOWS", False)
    override = _executable(tmp_path / "override" / "codex")
    on_path = _executable(tmp_path / "path" / "codex")
    js = tmp_path / "codex.js"
    js.touch()
    node = _executable(tmp_path / "path" / "node")
    monkeypatch.setattr(codex_launcher.shutil, "which", {"codex": str(on_path), "node": str(node)}.get)
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("USERPROFILE", str(tmp_path))
    monkeypatch.setenv("CODEX_BIN_PATH", "~/override/codex")
    monkeypatch.setenv("CODEX_JS_PATH", str(js))
    assert codex_launcher.resolve_codex_base_cmd() == [str(override)]
    override.unlink()
    assert codex_launcher.resolve_codex_base_cmd() == [str(node), str(js.resolve())]
    js.unlink()
    assert codex_launcher.resolve_codex_base_cmd() == [str(on_path)]


def test_posix_codex_common_install_paths_and_newest_nvm(monkeypatch, tmp_path):
    monkeypatch.setattr(codex_launcher, "_WINDOWS", False)
    monkeypatch.setattr(codex_launcher.shutil, "which", lambda _: None)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    monkeypatch.delenv("CODEX_BIN_PATH", raising=False)
    monkeypatch.delenv("CODEX_JS_PATH", raising=False)
    system = (tmp_path / "homebrew", tmp_path / "usr-local")
    monkeypatch.setattr(codex_launcher, "_SYSTEM_BIN_DIRS", system)
    candidates = [_executable(directory / "codex") for directory in system]
    candidates += [
        _executable(tmp_path / directory / "codex") for directory in (
            ".local/bin", ".npm-global/bin", ".volta/bin", ".bun/bin", "Library/pnpm", ".local/share/pnpm",
            ".nvm/versions/node/v22.10.0/bin", ".nvm/versions/node/v22.9.10/bin", ".nvm/versions/node/v9.99.0/bin",
        )
    ]
    for candidate in candidates:
        assert codex_launcher.resolve_codex_base_cmd() == [str(candidate)]
        candidate.unlink()
    assert codex_launcher.resolve_codex_base_cmd() == ["codex"]


@pytest.mark.parametrize("platform", ["darwin", "linux", "win32"])
def test_subprocess_env_prepends_selected_bin_and_macos_system_bins(monkeypatch, tmp_path, platform):
    monkeypatch.setattr(codex_launcher.sys, "platform", platform)
    homebrew = tmp_path / "homebrew"
    homebrew.mkdir()
    monkeypatch.setattr(codex_launcher, "_SYSTEM_BIN_DIRS", (homebrew, tmp_path / "missing"))
    launcher = tmp_path / "codex install" / "codex"
    original = os.pathsep.join(["first", str(launcher.parent), "last"])
    monkeypatch.setenv("PATH", original)
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "env-home"))
    monkeypatch.setattr(codex_launcher.shutil, "which", lambda _: str(launcher))
    env = codex_launcher.build_subprocess_env(["codex", "exec"])
    expected = [str(launcher.parent)]
    if platform == "darwin":
        expected.append(str(homebrew))
    assert env["PATH"].split(os.pathsep) == [*expected, "first", "last"]
    assert env["CODEX_HOME"] == str(tmp_path / "env-home")
    assert os.environ["PATH"] == original
    explicit = codex_launcher.build_subprocess_env([str(launcher)], tmp_path / "explicit")
    assert explicit["PATH"] == env["PATH"]
    assert explicit["CODEX_HOME"] == str(tmp_path / "explicit")


@pytest.mark.asyncio
async def test_server_only_applies_installed_default_profile(monkeypatch, tmp_path):
    manager = SimpleNamespace(start=AsyncMock(return_value={"status": "running"}), codex_home=tmp_path)
    monkeypatch.setattr(server, "task_manager", manager)
    monkeypatch.setenv("CODEXMCP_DEFAULT_PROFILE", "mcp-astra")
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "different-home"))
    assert not codex_launcher.profile_exists("../mcp-astra", tmp_path)

    await server.codex_start("prompt", tmp_path)
    assert manager.start.await_args.kwargs["profile"] is None

    (tmp_path / "config.toml").write_text("[profiles.mcp-astra]\n", encoding="utf-8")
    await server.codex_start("prompt", tmp_path)
    assert manager.start.await_args.kwargs["profile"] == "mcp-astra"

    (tmp_path / "config.toml").write_text("[invalid", encoding="utf-8")
    (tmp_path / "mcp-astra.config.toml").touch()
    await server.codex_start("prompt", tmp_path)
    assert manager.start.await_args.kwargs["profile"] == "mcp-astra"

    await server.codex_start("prompt", tmp_path, profile="explicit")
    assert manager.start.await_args.kwargs["profile"] == "explicit"


def test_cli_without_arguments_starts_mcp(monkeypatch):
    run = Mock()
    monkeypatch.setattr(server, "run", run)
    cli.main([])
    run.assert_called_once_with()


def test_cli_quota_prints_latest_local_snapshot(monkeypatch, tmp_path, capsys):
    monkeypatch.setenv("CODEX_HOME", str(tmp_path))
    cli.main(["--quota"])
    assert json.loads(capsys.readouterr().out) == {
        "found": False, "recorded_at": None, "primary": None, "secondary": None,
        "max_used_percent": None, "tier": None, "rate_limit_reached_type": None,
    }

    # A weekly-only account can have its weekly quota in the primary slot.
    timestamp = "2026-01-01T08:00:00+00:00"
    sessions = tmp_path / "sessions"
    sessions.mkdir()
    limits = {
        "primary": {"used_percent": 72.5, "resets_at": 1_800_000_000, "window_minutes": 10080},
        "secondary": None,
        "plan_type": "pro",
        "rate_limit_reached_type": "primary_rate_limit",
    }
    event = {
        "type": "event_msg", "timestamp": timestamp,
        "payload": {"type": "token_count", "rate_limits": limits},
    }
    rollout = sessions / "rollout-fixture.jsonl"
    rollout.write_text(json.dumps(event) + "\n", encoding="utf-8")
    cli.main(["--quota"])
    assert json.loads(capsys.readouterr().out) == {
        "found": True, "recorded_at": datetime.fromisoformat(timestamp).timestamp(),
        "primary": {"used_percent": 72.5, "resets_at": 1_800_000_000}, "secondary": None,
        "max_used_percent": 72.5, "tier": "pro", "rate_limit_reached_type": "primary_rate_limit",
    }

    limits["secondary"] = {"used_percent": 95, "resets_at": 1_800_000_001, "window_minutes": 300}
    rollout.write_text(json.dumps(event) + "\n", encoding="utf-8")
    cli.main(["--quota"])
    result = json.loads(capsys.readouterr().out)
    assert result["secondary"] == {"used_percent": 95, "resets_at": 1_800_000_001}
    assert result["max_used_percent"] == 95


def test_cli_init_profiles_preserves_existing_until_forced(monkeypatch, tmp_path):
    home = tmp_path / "new-codex-home"
    monkeypatch.setenv("CODEX_HOME", str(home))
    expected = {
        "mcp-luna": ("gpt-6-luna", "low"), "mcp-sol": ("gpt-6.2-sol", "medium"),
        "mcp-astra": ("gpt-6.2-astra", "high"), "mcp-terra": ("gpt-6.1-terra", "medium"),
        "astra-xhigh": ("gpt-6.2-astra", "xhigh"),
    }
    cli.main(["--init-profiles"])
    assert {path.name for path in home.iterdir()} == {f"{name}.config.toml" for name in expected}
    existing = home / "mcp-luna.config.toml"
    existing.write_text('model = "custom"\n', encoding="utf-8")
    cli.main(["--init-profiles"])
    assert tomllib.loads(existing.read_text(encoding="utf-8")) == {"model": "custom"}
    cli.main(["--init-profiles", "--force"])
    for name, (model, effort) in expected.items():
        config = tomllib.loads((home / f"{name}.config.toml").read_text(encoding="utf-8"))
        assert (config["model"], config["model_reasoning_effort"]) == (model, effort)
        assert config["features"] == dict.fromkeys(
            ["multi_agent_v2", "plugins", "apps", "computer_use", "goals", "memories", "daemon_auto_start"],
            False,
        )
        assert config["memories"] == {"generate_memories": False, "use_memories": False}
        assert config["mcp_servers"] == {"node_repl": {"enabled": False}}
        assert codex_launcher.profile_exists(name)


@pytest.mark.parametrize("args", [["--force"], ["--quota", "--force"], ["--quota", "--init-profiles"]])
def test_cli_rejects_invalid_flag_combinations(args):
    with pytest.raises(SystemExit) as error:
        cli.main(args)
    assert error.value.code == 2
