import asyncio
import atexit
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sys
import time
from uuid import uuid4

import pytest
import pytest_asyncio

from codexmcp import server
from codexmcp.task_manager import TaskManager
from codexmcp.win_job import ManagedSubprocess


_MOCK_CODEX = """
import json
import os
from pathlib import Path
import sys
import time


def emit(kind, **fields):
    print(json.dumps({"type": kind, **fields}), flush=True)


def wait_for_signal(name):
    signal = Path(name)
    deadline = time.monotonic() + 15
    while not signal.exists():
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Missing test signal {name}")
        time.sleep(0.01)


def emit_failure(number):
    emit("item.completed", item={
        "id": f"command-{number}",
        "type": "command_execution",
        "command": f"python check_{number}.py",
        "exit_code": 1,
        "aggregated_output": "ValueError: repeated mock failure",
        "status": "failed",
    })


mode, session_id = sys.argv[1:]
prompt = sys.stdin.buffer.read().decode("utf-8")
emit("thread.started", thread_id=session_id)
emit("turn.started")

if mode == "loop":
    emit_failure(1)
    emit_failure(2)
    wait_for_signal("advance")
    emit_failure(3)
elif mode == "quota":
    wait_for_signal("advance")
    rollout = Path(os.environ["CODEX_HOME"]) / "sessions" / f"rollout-{session_id}.jsonl"
    with rollout.open("ab") as stream:
        stream.write(Path("quota-update.jsonl").read_bytes())

if mode != "stall":
    wait_for_signal("finish")

emit("item.completed", item={"id": "answer", "type": "agent_message", "text": prompt})
if mode != "stall":
    emit("turn.completed", usage={"input_tokens": 10, "output_tokens": 2})
"""


class ObservedProcess(ManagedSubprocess):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.kill_attempts = []

    def kill_tree(self, *args, **kwargs):
        was_running = self.poll() is None
        remaining = super().kill_tree(*args, **kwargs)
        self.kill_attempts.append((was_running, remaining))
        return remaining


@dataclass
class MockRun:
    workspace: Path
    mode: str
    session_id: str
    rollout: Path
    command_built: bool = False
    process: ObservedProcess | None = None

    def signal(self, name):
        (self.workspace / name).touch()


@pytest_asyncio.fixture
async def mock_run(tmp_path, monkeypatch):
    script = tmp_path / "mock_codex.py"
    script.write_text(_MOCK_CODEX, encoding="utf-8")
    codex_home = tmp_path / "codex-home"
    sessions = codex_home / "sessions"
    sessions.mkdir(parents=True)
    runs = {}

    def prepare(mode):
        session_id = str(uuid4())
        workspace = tmp_path / session_id
        workspace.mkdir()
        run = MockRun(workspace, mode, session_id, sessions / f"rollout-{session_id}.jsonl")
        runs[workspace] = run
        return run

    def build_command(*, cd, **_options):
        run = runs[cd]
        run.command_built = True
        return [sys.executable, "-I", "-S", "-u", str(script), run.mode, run.session_id]

    def start_process(args, *, cwd, **kwargs):
        process = ObservedProcess(args, cwd=cwd, **kwargs)
        runs[cwd].process = process
        return process

    manager = TaskManager(
        process_factory=start_process,
        command_builder=build_command,
        state_dir=tmp_path / "state",
        codex_home=codex_home,
    )
    monkeypatch.setattr(server, "task_manager", manager)
    try:
        yield prepare
    finally:
        try:
            async with asyncio.timeout(8):
                tasks = await manager.status()
                await asyncio.gather(*(manager.cancel(task["task_id"]) for task in tasks["active"]))
        finally:
            atexit.unregister(manager._shutdown)
            await asyncio.to_thread(manager._shutdown)


async def _poll_until(task_id, predicate, *, wait_seconds=5):
    # Status long polling returns on new events as well as on completion.
    cursor = 0
    async with asyncio.timeout(8):
        while True:
            status = await server.codex_status(task_id, wait_seconds=wait_seconds, cursor=cursor)
            if predicate(status) or status["result"] is not None:
                return status
            cursor = status["next_cursor"]


async def _running(task_id, run, *, events=2):
    status = await _poll_until(
        task_id, lambda item: item["status"] == "running" and item["progress"]["events"] >= events,
    )
    assert status["status"] == "running", status
    assert status["SESSION_ID"] == run.session_id
    assert run.process is not None
    assert run.process.poll() is None
    return status


async def _within_50_ms(operation, *args, **kwargs):
    started = time.perf_counter()
    async with asyncio.timeout(0.050):
        result = await operation(*args, **kwargs)
    elapsed = time.perf_counter() - started
    assert elapsed <= 0.050, f"{operation.__name__} took {elapsed * 1000:.1f} ms"
    return result


def _assert_tree_killed(run):
    assert run.process is not None
    assert run.process.kill_attempts == [(True, 0)]
    assert run.process.poll() is not None
    assert run.process.sample_activity().active_processes == 0


def _rollout_event(used_percent, timestamp, reset, *, input_tokens):
    return json.dumps({
        "timestamp": timestamp.isoformat(),
        "type": "event_msg",
        "payload": {
            "type": "token_count",
            "info": {"total_token_usage": {"input_tokens": input_tokens}},
            "rate_limits": {"primary": {
                "used_percent": used_percent, "window_minutes": 300, "resets_at": reset.timestamp(),
            }},
        },
    }) + "\n"


@pytest.mark.asyncio
async def test_status_and_cancel_respond_within_50_ms_while_two_tasks_run(mock_run):
    first, second = mock_run("complete"), mock_run("complete")
    started = await asyncio.gather(
        server.codex_start("first answer", first.workspace),
        server.codex_start("second answer", second.workspace),
    )
    first_id, second_id = (task["task_id"] for task in started)
    await asyncio.gather(_running(first_id, first), _running(second_id, second))

    status = await _within_50_ms(server.codex_status, first_id, wait_seconds=0)
    assert status["status"] == "running"
    cancelled = await _within_50_ms(server.codex_cancel, second_id)
    assert cancelled["status"] == "cancelled"
    assert first.process.poll() is None
    _assert_tree_killed(second)

    first.signal("finish")
    finished = await _poll_until(first_id, lambda status: status["result"] is not None)
    assert finished["status"] == "done"
    assert finished["result"]["agent_messages"] == "first answer"


@pytest.mark.asyncio
async def test_sync_timeout_promotes_same_run_and_status_returns_success(mock_run):
    run = mock_run("complete")
    promoted = await server.codex(
        "promoted answer", run.workspace, sync_timeout_sec=0.3, promote_on_timeout=True,
    )

    assert promoted["status"] == "promoted_to_async"
    task_id = promoted["task_id"]
    await _running(task_id, run)
    run.signal("finish")
    finished = await _poll_until(task_id, lambda status: status["result"] is not None, wait_seconds=5)

    assert finished["task_id"] == task_id
    assert finished["status"] == "done"
    assert finished["result"]["success"] is True
    assert finished["result"]["SESSION_ID"] == run.session_id
    assert finished["result"]["agent_messages"] == "promoted answer"


@pytest.mark.asyncio
async def test_zero_exit_without_turn_completed_is_stall(mock_run):
    run = mock_run("stall")
    started = await server.codex_start("partial answer", run.workspace)
    finished = await _poll_until(started["task_id"], lambda status: status["result"] is not None)

    assert finished["status"] == "stall"
    assert finished["result"]["exit_code"] == 0
    assert finished["result"]["success"] is False
    assert finished["result"]["SESSION_ID"] == run.session_id
    assert finished["result"]["agent_messages"] == "partial answer"
    assert "turn.completed" in finished["result"]["error"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("mode", "expected_status", "reason"),
    [
        ("loop", "aborted_loop", "L2: repeated error fingerprint"),
        ("quota", "aborted_quota", "P1: task 5h quota delta reached its limit"),
    ],
    ids=["repeated-error", "rollout-quota"],
)
async def test_watchdog_kills_process_and_keeps_log_and_session(mock_run, mode, expected_status, reason):
    run = mock_run(mode)
    start_options = {}
    if mode == "quota":
        now = datetime.now(timezone.utc)
        reset = now + timedelta(hours=1)
        run.rollout.write_text(
            _rollout_event(20, now - timedelta(seconds=1), reset, input_tokens=10), encoding="utf-8",
        )
        (run.workspace / "quota-update.jsonl").write_text(
            _rollout_event(26, now, reset, input_tokens=20), encoding="utf-8",
        )
        start_options = {"SESSION_ID": run.session_id, "max_5h_quota_delta_pct": 5}

    started = await server.codex_start("watchdog test", run.workspace, **start_options)
    task_id = started["task_id"]
    running = await _running(task_id, run, events=4 if mode == "loop" else 2)
    if mode == "quota":
        assert running["quota"]["account_5h_used_pct"] == 20
        assert running["quota"]["delta_5h_used_pct"] == 0
    else:
        assert running["progress"]["commands"] == 2

    run.signal("advance")
    finished = await _poll_until(task_id, lambda status: status["result"] is not None)
    result = finished["result"]

    assert finished["status"] == expected_status
    assert finished["SESSION_ID"] == result["SESSION_ID"] == run.session_id
    assert result["success"] is False
    assert reason in result["error"]
    _assert_tree_killed(run)
    log_path = Path(result["log_path"])
    assert log_path == run.workspace.parent / "state" / "runs" / f"{task_id}.jsonl"
    events = [json.loads(line) for line in log_path.read_text(encoding="utf-8").splitlines()]
    assert events[:2] == [{"type": "thread.started", "thread_id": run.session_id}, {"type": "turn.started"}]
    if mode == "loop":
        assert [event["item"]["id"] for event in events[2:]] == ["command-1", "command-2", "command-3"]
    else:
        assert result["quota"]["account_5h_used_pct"] == 26
        assert result["quota"]["delta_5h_used_pct"] == 6


@pytest.mark.asyncio
async def test_cancel_is_idempotent_and_leaves_no_running_process(mock_run):
    run = mock_run("complete")
    started = await server.codex_start("cancel me", run.workspace)
    task_id = started["task_id"]
    await _running(task_id, run)

    async with asyncio.timeout(8):
        first = await server.codex_cancel(task_id, reason="stop mock run")
        second = await server.codex_cancel(task_id, reason="retry cancel")

    assert first == second
    assert first["status"] == "cancelled"
    assert first["SESSION_ID"] == run.session_id
    assert first["reason"] == "stop mock run"
    _assert_tree_killed(run)


@pytest.mark.asyncio
async def test_preflight_rejects_at_92_percent_before_launching(mock_run):
    run = mock_run("complete")
    now = datetime.now(timezone.utc)
    run.rollout.write_text(
        _rollout_event(92, now, now + timedelta(hours=1), input_tokens=10), encoding="utf-8",
    )

    rejected = await server.codex_start("reject before launch", run.workspace)

    assert rejected["status"] == "quota_exhausted"
    assert rejected["quota"]["account_5h_used_pct"] == 92
    assert "task_id" not in rejected
    assert await server.codex_status() == {"active": [], "recent": []}
    assert run.command_built is False
    assert run.process is None
