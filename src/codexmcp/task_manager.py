"""Run Codex tasks independently of the requests that start them."""

from __future__ import annotations

import asyncio
import atexit
from collections import deque
from contextlib import suppress
from dataclasses import asdict, dataclass, field
import io
import json
import os
from pathlib import Path
import re
import tempfile
import threading
import time
from typing import Any
from uuid import uuid4

from .codex_launcher import build_codex_command
from .rollout_quota import AccountPreflightQuota, QuotaTracker, TaskQuota, read_account_preflight_quota
from .watchdog import TaskWatchdog, WatchdogConfig, WatchdogVerdict
from .win_job import ManagedSubprocess


ACTIVE = frozenset({"starting", "running"})
TERMINAL = frozenset({
    "done", "stall", "failed", "cancelled", "aborted_loop", "aborted_silence",
    "aborted_quota", "aborted_timeout",
})
_TICK_SEC = 3.0
_LOG_TTL_SEC = 7 * 24 * 60 * 60
_EVENT_CAPACITY = 64
_PIN_CAPACITY = 12
_STATUS_BYTES = 1500
_MESSAGE_BYTES = 12 * 1024
_RECONNECT = re.compile(r"^Reconnecting\.\.\.\s+\d+/\d+", re.IGNORECASE)
_TASK_ID = re.compile(r"[0-9a-f]{32}")
_EMPTY_QUOTA = TaskQuota(0.0, 0.0, None, None, None, False)


def _short(value: str, size: int = 100) -> str:
    return " ".join(value[:size * 4].split()).encode("utf-8", "replace")[:size].decode("utf-8", "ignore")


def _event(line: str | bytes) -> dict[str, Any] | None:
    try:
        value = json.loads(line)
    except (ValueError, RecursionError):
        return None
    return value if isinstance(value, dict) else None


@dataclass
class _Task:
    task_id: str
    session_id: str | None
    loop: asyncio.AbstractEventLoop
    log_path: Path
    started_at: float = field(default_factory=time.time)
    started_mono: float = field(default_factory=time.monotonic)
    status: str = "starting"
    ended_at: float | None = None
    exit_code: int | None = None
    reason: str | None = None
    pending: tuple[str, str] | None = None
    last_progress: float = field(default_factory=time.monotonic)
    completed_turn: bool = False
    quota: TaskQuota = _EMPTY_QUOTA
    warnings: deque[str] = field(default_factory=lambda: deque(maxlen=2))
    stderr: str = ""
    errors: deque[str] = field(default_factory=lambda: deque(maxlen=5))
    files: set[str] = field(default_factory=set)
    commands: set[str] = field(default_factory=set)
    events: deque[tuple[int, str, bool]] = field(default_factory=deque)
    pinned: deque[tuple[int, str, bool]] = field(default_factory=lambda: deque(maxlen=_PIN_CAPACITY))
    cursor: int = 0
    guard: Any = field(default_factory=threading.RLock)
    wake: threading.Event = field(default_factory=threading.Event)
    changed: asyncio.Event = field(default_factory=asyncio.Event)
    stop_wait: asyncio.Event = field(default_factory=asyncio.Event)
    done: asyncio.Event = field(default_factory=asyncio.Event)
    notification_pending: bool = False
    session_lock: asyncio.Lock | None = None

    def notify(self) -> None:
        with self.guard:
            if self.notification_pending:
                return
            self.notification_pending = True
        with suppress(RuntimeError):  # The event loop may already be closing.
            self.loop.call_soon_threadsafe(self._notify_on_loop)

    def _notify_on_loop(self) -> None:
        with self.guard:
            self.notification_pending = False
        self.changed.set()

    def add_event(self, summary: str, *, pinned: bool = False) -> None:
        self.cursor += 1
        if len(self.events) == _EVENT_CAPACITY:
            oldest = self.events.popleft()
            if oldest[2]:
                self.pinned.append(oldest)
        self.events.append((self.cursor, _short(summary), pinned))
        self.notify()

    def request_stop(self, status: str, reason: str) -> None:
        with self.guard:
            if self.status in ACTIVE and self.pending is None and self.ended_at is None:
                self.pending = (status, _short(reason, 200))
                self.wake.set()

    def delta(self, cursor: int | None) -> dict[str, Any]:
        after = 0 if cursor is None else min(max(0, cursor), self.cursor)
        floor = self.events[0][0] - 1 if self.events else self.cursor
        available = [entry for entry in (*self.pinned, *self.events) if entry[0] > after]
        page = available[:5]
        result = {
            "delta_events": [{"cursor": seq, "summary": summary} for seq, summary, _ in page],
            "next_cursor": page[-1][0] if len(available) > len(page) else self.cursor,
        }
        if after < floor:
            result["cursor_reset_to"] = floor
        elif cursor is not None and cursor > self.cursor:
            result["cursor_reset_to"] = self.cursor
        return result

    def record(self) -> dict[str, Any]:
        return {
            "task_id": self.task_id, "SESSION_ID": self.session_id, "status": self.status,
            "started_at": self.started_at, "ended_at": self.ended_at,
            "exit_code": self.exit_code, "reason": self.reason, "quota": asdict(self.quota),
            "changed_files": sorted(self.files), "errors": list(self.errors),
        }


class TaskManager:
    """Expose async task controls while worker threads own process and disk I/O."""

    def __init__(
        self, process_factory=ManagedSubprocess, command_builder=build_codex_command, *,
        state_dir: Path | None = None, codex_home: Path | None = None,
        ttl_sec: float = _LOG_TTL_SEC,
    ) -> None:
        self.process_factory = process_factory
        self.command_builder = command_builder
        self.state_dir = Path(state_dir) if state_dir is not None else Path.home() / ".codexmcp"
        self.codex_home = codex_home
        self.ttl_sec = ttl_sec
        self._tasks: dict[str, _Task] = {}
        self._session_locks: dict[str, asyncio.Lock] = {}
        self._background: set[asyncio.Task] = set()
        self._index_lock = threading.Lock()
        self._quota_lock = threading.Lock()
        self._preflight_lock = threading.Lock()
        self._preflight_at = float("-inf")
        self._preflight: AccountPreflightQuota | None = None
        self._tracker: QuotaTracker | None = None
        self._tracked: set[str] = set()
        self._process_lock = threading.Lock()
        self._processes: dict[str, Any] = {}
        self._closing = False
        atexit.register(self._shutdown)

    async def warm_preflight(self) -> None:
        await asyncio.to_thread(self._account_preflight)

    def _account_preflight(self) -> AccountPreflightQuota | None:
        with self._preflight_lock:
            if time.monotonic() - self._preflight_at >= _TICK_SEC:
                self._preflight = read_account_preflight_quota(self.codex_home)
                self._preflight_at = time.monotonic()
            return self._preflight

    async def start(
        self, prompt: str, cd: Path, *, sandbox: str = "read-only",
        session_id: str | None = None, profile: str | None = None, model: str | None = None,
        image=(), skip_git_repo_check: bool = True, yolo: bool = False,
        config: WatchdogConfig | None = None, initial_wait_sec: float = 0,
    ) -> dict[str, Any]:
        preflight = await asyncio.to_thread(self._account_preflight)
        quota = _EMPTY_QUOTA
        if preflight is not None and not preflight.expired:
            windows = (preflight.window_5h, preflight.window_7d)
            if all(window is None or window.resets_at > time.time() for window in windows):
                quota = TaskQuota(
                    0.0, 0.0, preflight.account_5h_used_pct, preflight.account_7d_used_pct,
                    preflight.rate_limit_reached_type, False,
                )
                if quota.rate_limit_reached_type or (quota.account_5h_used_pct or 0) >= 92:
                    return {
                        "status": "quota_exhausted", "SESSION_ID": session_id,
                        "quota": asdict(quota), "next_action_hint": "Wait for the quota reset.",
                    }

        self._expire_memory()
        task_id = uuid4().hex
        task = _Task(task_id, session_id, asyncio.get_running_loop(), self._log_path(task_id), quota=quota)
        self._tasks[task_id] = task
        options = dict(
            cd=cd, sandbox=sandbox, session_id=session_id, profile=profile, model=model,
            image=image, skip_git_repo_check=skip_git_repo_check, yolo=yolo, codex_home=self.codex_home,
        )
        worker = asyncio.create_task(self._launch(task, prompt, options, config or WatchdogConfig(), preflight))
        self._background.add(worker)
        worker.add_done_callback(self._background.discard)
        if initial_wait_sec > 0:
            return await self.status(task_id, wait_seconds=initial_wait_sec)
        return self._snapshot(task, None)

    async def _launch(
        self, task: _Task, prompt: str, options: dict, config: WatchdogConfig,
        preflight: AccountPreflightQuota | None,
    ) -> None:
        try:
            await asyncio.to_thread(self._update_index, task.record())
            if task.session_id and not task.stop_wait.is_set():
                lock = self._session_locks.setdefault(task.session_id, asyncio.Lock())
                acquire = asyncio.create_task(lock.acquire())
                stop = asyncio.create_task(task.stop_wait.wait())
                await asyncio.wait((acquire, stop), return_when=asyncio.FIRST_COMPLETED)
                stop.cancel()
                if acquire.done():
                    task.session_lock = lock
                else:
                    acquire.cancel()
                    with suppress(asyncio.CancelledError):
                        await acquire

            threading.Thread(
                target=self._supervise, args=(task, prompt, options, config, preflight),
                name=f"codex-watchdog-{task.task_id}", daemon=True,
            ).start()
        except Exception as exc:
            with task.guard:
                status, reason = task.pending or ("failed", _short(str(exc), 200))
                task.ended_at = time.time()
                record = task.record()
                record.update(status=status, reason=reason)
            with suppress(OSError):
                await asyncio.to_thread(self._update_index, record)
            self._publish_terminal(task, status, reason)

    async def _bind_session(self, task: _Task, session_id: str) -> None:
        if task.session_id == session_id:
            return
        if task.session_id is not None:
            raise ValueError("Codex reported a different SESSION_ID")
        if session_id in self._session_locks:
            raise RuntimeError("Codex reported a SESSION_ID already in use")
        lock = asyncio.Lock()
        await lock.acquire()  # A new lock acquires without yielding.
        self._session_locks[session_id] = lock
        with task.guard:
            task.session_lock = lock
            task.session_id = session_id

    def _register_quota(self, task: _Task, session_id: str, preflight: AccountPreflightQuota | None) -> None:
        with self._quota_lock:
            if task.task_id in self._tracked:
                return
            if self._tracker is None:
                self._tracker = QuotaTracker(self.codex_home, preflight=preflight)
            self._tracker.register_task(task.task_id, session_id)
            self._tracked.add(task.task_id)
            quota = self._tracker.poll()[task.task_id]
            with task.guard:
                task.quota = quota

    def _poll_quota(self, task: _Task, *, finish: bool = False) -> TaskQuota | None:
        with self._quota_lock:
            if task.task_id not in self._tracked:
                return None
            assert self._tracker is not None
            if finish:
                quota = self._tracker.finish_task(task.task_id)
                self._tracked.remove(task.task_id)
            else:
                quota = self._tracker.poll()[task.task_id]
            with task.guard:
                task.quota = quota
        return quota

    def _supervise(
        self, task: _Task, prompt: str, options: dict, config: WatchdogConfig,
        preflight: AccountPreflightQuota | None,
    ) -> None:
        process = None
        workers: list[threading.Thread] = []
        exit_code = None
        failure = None
        try:
            task.log_path.parent.mkdir(parents=True, exist_ok=True)
            task.log_path.touch()
            if not task.wake.is_set():
                command = self.command_builder(**options)
                if task.session_id:
                    self._register_quota(task, task.session_id, preflight)
                if not task.wake.is_set():
                    env = os.environ.copy()
                    if self.codex_home is not None:
                        env["CODEX_HOME"] = os.fspath(self.codex_home)
                    with self._process_lock:
                        if self._closing:
                            raise RuntimeError("Task manager is shutting down")
                        process = self.process_factory(command, cwd=options["cd"], env=env, text=False)
                        self._processes[task.task_id] = process

                    sandbox = "danger-full-access" if options["yolo"] else options["sandbox"]
                    watchdog = TaskWatchdog(config, time.monotonic(), sandbox)
                    with task.guard:
                        task.status = "running"
                    for role, target, args in (
                        ("stdout", self._read_stdout, (task, process, watchdog, preflight)),
                        ("stderr", self._drain_stderr, (task, process.stderr)),
                        ("stdin", self._write_prompt, (task, process.stdin, prompt)),
                    ):
                        worker = threading.Thread(
                            target=target, args=args, name=f"codex-{role}-{task.task_id}", daemon=True,
                        )
                        worker.start()
                        workers.append(worker)
                    exit_code = self._watch(task, process, watchdog)
        except Exception as exc:
            failure = _short(str(exc), 200) or type(exc).__name__

        if process is not None:
            if exit_code is None:
                with suppress(Exception):
                    exit_code = process.poll()
            self._drain_tree(task, process)
            for worker in workers:
                worker.join()
            if exit_code is None:
                with suppress(Exception):
                    exit_code = process.poll()
            for stream in (process.stdin, process.stdout, process.stderr):
                with suppress(OSError, ValueError):
                    stream.close()
            with self._process_lock:
                self._processes.pop(task.task_id, None)
        try:
            self._poll_quota(task, finish=True)
        except Exception as exc:
            with task.guard:
                task.errors.append(_short(f"Quota refresh failed: {exc}", 200))

        with task.guard:
            task.exit_code = exit_code
            if task.pending:
                status, reason = task.pending
            elif failure is not None:
                status, reason = "failed", failure
            elif exit_code != 0:
                status, reason = "failed", f"Codex exited with code {exit_code}."
            elif not task.completed_turn:
                status, reason = "stall", "Codex exited without a valid turn.completed event."
            else:
                status, reason = "done", None
            if status != "done" and task.stderr.strip():
                task.errors.append(_short(task.stderr.strip(), 300))
            task.ended_at = time.time()
            record = task.record()
            record.update(status=status, reason=reason)
        try:
            self._update_index(record)
        except OSError as exc:
            with task.guard:
                task.errors.append(_short(f"Index update failed: {exc}", 200))
        with suppress(RuntimeError):
            task.loop.call_soon_threadsafe(self._publish_terminal, task, status, reason)

    def _watch(self, task: _Task, process, watchdog: TaskWatchdog) -> int | None:
        while True:
            if task.wake.is_set() or (exit_code := process.poll()) is not None:
                return process.poll()
            quota = self._poll_quota(task)
            sample = process.sample_activity()
            with task.guard:
                self._apply_verdict(task, watchdog.on_tick(time.monotonic(), sample, quota))
            if task.wake.wait(_TICK_SEC):
                return process.poll()

    def _drain_tree(self, task: _Task, process) -> None:
        reported = False
        while True:
            try:
                remaining = process.kill_tree()
                if remaining == 0:
                    return
                detail = f"Waiting for {remaining} remaining process(es)."
            except Exception as exc:
                detail = f"Process-tree cleanup failed: {exc}"
            if not reported:
                with task.guard:
                    task.warnings.append(_short(detail))
                    task.add_event(detail, pinned=True)
                reported = True
            time.sleep(_TICK_SEC)

    @staticmethod
    def _write_prompt(task: _Task, stdin, prompt: str) -> None:
        try:
            with stdin:
                stdin.write(prompt if isinstance(stdin, io.TextIOBase) else prompt.encode("utf-8"))
        except (BrokenPipeError, OSError, ValueError) as exc:
            # Early CLI exits close stdin. The exit code and JSON stream decide their outcome.
            with task.guard:
                task.errors.append(_short(f"Prompt input: {exc}", 200))

    @staticmethod
    def _drain_stderr(task: _Task, stderr) -> None:
        try:
            with stderr:
                read = getattr(stderr, "read1", stderr.read)
                while chunk := read(4096):
                    if isinstance(chunk, bytes):
                        chunk = chunk.decode("utf-8", "replace")
                    with task.guard:
                        task.stderr = (task.stderr + chunk)[-4096:]
        except (OSError, ValueError):
            pass

    def _read_stdout(
        self, task: _Task, process, watchdog: TaskWatchdog, preflight: AccountPreflightQuota | None,
    ) -> None:
        try:
            with process.stdout as stdout, task.log_path.open("ab", buffering=0) as log:
                for line in stdout:
                    log.write(line.encode("utf-8") if isinstance(line, str) else line)
                    event = _event(line)
                    if event is None:
                        with task.guard:
                            task.add_event("Invalid stdout JSON", pinned=True)
                        continue
                    thread_id = event.get("thread_id")
                    if isinstance(thread_id, str) and thread_id and thread_id != task.session_id:
                        binding = asyncio.run_coroutine_threadsafe(self._bind_session(task, thread_id), task.loop)
                        try:
                            binding.result(timeout=5)
                        except Exception:
                            binding.cancel()
                            raise
                        self._register_quota(task, thread_id, preflight)
                    with task.guard:
                        self._consume(task, event, watchdog)
        except Exception as exc:
            task.request_stop("failed", f"Could not read Codex stdout: {exc}")
        finally:
            # EOF can arrive before the process exit is observable.
            with suppress(Exception):
                if process.poll() is not None:
                    task.wake.set()

    def _consume(self, task: _Task, event: dict[str, Any], watchdog: TaskWatchdog) -> None:
        kind = event.get("type")
        if not isinstance(kind, str):
            return
        now = time.monotonic()
        if kind.startswith(("thread.", "turn.", "item.")):
            task.last_progress = now
        if kind in {"turn.started", "turn.failed"}:
            task.completed_turn = False
        elif kind == "turn.completed" and isinstance(event.get("usage", {}), dict):
            task.completed_turn = True

        detail = ""
        item = event.get("item")
        if isinstance(item, dict):
            item_type = item.get("type")
            if isinstance(item_type, str):
                detail = item_type
            if item_type == "command_execution":
                if isinstance(item.get("id"), str):
                    task.commands.add(item["id"])
                if isinstance(item.get("command"), str):
                    detail = item["command"]
            elif item_type == "file_change" and kind == "item.completed" and item.get("status") != "failed":
                changes = item.get("changes")
                if isinstance(changes, list):
                    task.files.update(
                        change["path"] for change in changes
                        if isinstance(change, dict) and isinstance(change.get("path"), str) and change["path"]
                    )
            elif item_type == "agent_message" and isinstance(item.get("text"), str):
                detail = item["text"]
        if kind in {"error", "turn.failed"}:
            error = event.get("error")
            message = error.get("message") if isinstance(error, dict) else event.get("message")
            if isinstance(message, str):
                detail = message
                if not _RECONNECT.match(message):
                    task.errors.append(_short(message, 200))
        command_failed = (
            kind == "item.completed" and isinstance(item, dict)
            and item.get("type") == "command_execution"
            and (item.get("status") == "failed" or item.get("exit_code") not in (None, 0))
        )
        pinned = command_failed or kind in {"error", "thread.started", "turn.completed", "turn.failed"}
        task.add_event(f"{kind[:40]} {detail[:400]}", pinned=pinned)
        try:
            verdict = watchdog.on_json_event(event, now)
        except (TypeError, ValueError, AttributeError, OverflowError):
            task.add_event("Invalid Codex event fields", pinned=True)
        else:
            self._apply_verdict(task, verdict)

    @staticmethod
    def _apply_verdict(task: _Task, verdict: WatchdogVerdict) -> None:
        for warning in verdict.warnings:
            task.warnings.append(_short(warning, 80))
            task.add_event(warning, pinned=True)
        if verdict.should_abort and verdict.abort_state in TERMINAL and task.pending is None:
            reason = verdict.reason or verdict.abort_state
            task.request_stop(verdict.abort_state, reason)
            task.add_event(reason, pinned=True)

    def _publish_terminal(self, task: _Task, status: str, reason: str | None) -> None:
        if task.session_lock is not None:
            task.session_lock.release()
        with task.guard:
            task.status = status
            task.reason = reason
            task.add_event(f"{status} {reason or ''}", pinned=True)
        if task.session_id is not None and not any(
            other.session_id == task.session_id and other.status in ACTIVE for other in self._tasks.values()
        ):
            self._session_locks.pop(task.session_id, None)
        task.done.set()
        task.changed.set()

    async def wait(self, task_id: str, timeout: float) -> bool:
        task = self._tasks.get(task_id)
        if task is None:
            return True
        try:
            await asyncio.wait_for(task.done.wait(), max(0, timeout))
        except TimeoutError:
            return task.done.is_set()
        return True

    async def status(
        self, task_id: str | None = None, wait_seconds: float = 25,
        cursor: int | None = None, include_all_messages: bool = False,
    ) -> dict[str, Any]:
        self._expire_memory()
        if task_id is None:
            records = await asyncio.to_thread(self._update_index, None, set(self._tasks))
            for task in self._tasks.values():
                with task.guard:
                    records[task.task_id] = task.record()
            active, recent = [], []
            for record in sorted(records.values(), key=lambda entry: entry["started_at"], reverse=True):
                record = self._recovered(record)
                row = {key: record[key] for key in ("task_id", "SESSION_ID", "status", "started_at", "ended_at")}
                (active if row["status"] in ACTIVE else recent).append(row)
            return {"active": active, "recent": recent}

        task = self._tasks.get(task_id)
        if task is None:
            record = await self._find_record(task_id)
            if record is None:
                return self._not_found(task_id)
            result = await asyncio.to_thread(self._result, record, include_all_messages)
            return {
                "task_id": task_id, "SESSION_ID": record["SESSION_ID"], "status": record["status"],
                "delta_events": [], "next_cursor": 0, "result": result,
                **({"cursor_reset_to": 0} if cursor not in (None, 0) else {}),
            }

        deadline = task.loop.time() + min(45, max(0, wait_seconds))
        while True:
            task.changed.clear()
            snapshot = self._snapshot(task, cursor)
            remaining = deadline - task.loop.time()
            if snapshot["status"] in TERMINAL or snapshot["delta_events"] or remaining <= 0:
                break
            try:
                await asyncio.wait_for(task.changed.wait(), remaining)
            except TimeoutError:
                snapshot = self._snapshot(task, cursor)
                break
        if snapshot["status"] in TERMINAL:
            with task.guard:
                record = task.record()
            snapshot["result"] = await asyncio.to_thread(self._result, record, include_all_messages)
        return snapshot

    @staticmethod
    def _snapshot(task: _Task, cursor: int | None) -> dict[str, Any]:
        with task.guard:
            now = time.monotonic()
            elapsed = now - task.started_mono
            if task.ended_at is not None:
                elapsed = task.ended_at - task.started_at
            watchdog = {
                "warnings": list(task.warnings)[-1:],
                "reason": _short(task.pending[1], 80) if task.pending else None,
            }
            quota = asdict(task.quota)
            if quota["rate_limit_reached_type"]:
                quota["rate_limit_reached_type"] = _short(quota["rate_limit_reached_type"], 48)
            result = {
                "task_id": task.task_id, "SESSION_ID": task.session_id, "status": task.status,
                "elapsed_sec": round(max(0, elapsed), 2),
                "idle_sec": round(max(0, min(elapsed, now - task.last_progress)), 2),
                "progress": {
                    "events": task.cursor, "commands": len(task.commands), "files_changed": len(task.files),
                },
                **task.delta(cursor),
                "quota": quota, "watchdog": watchdog, "result": None,
                "next_action_hint": "Poll codex_status with next_cursor." if task.status in ACTIVE else None,
            }
        if result["status"] in ACTIVE:
            for width in (60, 32, 12):
                if len(json.dumps(result, ensure_ascii=False, indent=2).encode("utf-8")) <= _STATUS_BYTES:
                    break
                for event in result["delta_events"]:
                    event["summary"] = _short(event["summary"], width)
            while len(json.dumps(result, ensure_ascii=False, indent=2).encode("utf-8")) > _STATUS_BYTES:
                if len(result["delta_events"]) <= 1:
                    result["SESSION_ID"] = _short(result["SESSION_ID"] or "", 80) or None
                    break
                result["delta_events"].pop()
                result["next_cursor"] = result["delta_events"][-1]["cursor"]
        return result

    async def cancel(self, task_id: str, reason: str = "user_requested") -> dict[str, Any]:
        self._expire_memory()
        task = self._tasks.get(task_id)
        if task is None:
            record = await self._find_record(task_id)
            if record is None:
                return self._not_found(task_id)
        else:
            task.request_stop("cancelled", reason)
            task.stop_wait.set()
            await task.done.wait()
            with task.guard:
                record = task.record()
        return {key: record[key] for key in ("task_id", "SESSION_ID", "status", "reason", "changed_files", "quota")}

    @staticmethod
    def _not_found(task_id: str) -> dict[str, Any]:
        return {"task_id": task_id, "status": "not_found", "error": "Task ID was not found or has expired."}

    def _recovered(self, record: dict[str, Any]) -> dict[str, Any]:
        if record["status"] in ACTIVE and record["task_id"] not in self._tasks:
            return {**record, "status": "failed", "reason": "The task manager stopped before recording a result."}
        return record

    async def _find_record(self, task_id: str) -> dict[str, Any] | None:
        if not _TASK_ID.fullmatch(task_id):
            return None
        records = await asyncio.to_thread(self._update_index, None, set(self._tasks))
        return self._recovered(records[task_id]) if task_id in records else None

    def _log_path(self, task_id: str) -> Path:
        return self.state_dir / "runs" / f"{task_id}.jsonl"

    def _expire_memory(self) -> None:
        cutoff = time.time() - self.ttl_sec
        for task_id, task in list(self._tasks.items()):
            if task.done.is_set() and task.ended_at is not None and task.ended_at <= cutoff:
                del self._tasks[task_id]

    def _update_index(
        self, record: dict[str, Any] | None = None, retained: set[str] | None = None,
    ) -> dict[str, dict[str, Any]]:
        index = self.state_dir / "tasks.json"
        with self._index_lock:
            try:
                raw = json.loads(index.read_bytes())
            except (FileNotFoundError, ValueError):
                raw = {}
            records = {
                key: value for key, value in raw.items()
                if _TASK_ID.fullmatch(key) and isinstance(value, dict) and value.get("task_id") == key
                and isinstance(value.get("started_at"), (float, int))
                and isinstance(value.get("status"), str) and value["status"] in ACTIVE | TERMINAL
            } if isinstance(raw, dict) else {}
            cutoff = time.time() - self.ttl_sec
            expired = {
                key for key, entry in records.items()
                if (entry.get("ended_at") or entry["started_at"]) <= cutoff
                and (entry["status"] in TERMINAL or (retained is not None and key not in retained))
            }
            for key in expired:
                try:
                    self._log_path(key).unlink(missing_ok=True)
                except OSError:
                    continue
                del records[key]
            if record is not None:
                records[record["task_id"]] = record
            if record is not None or expired:
                self.state_dir.mkdir(parents=True, exist_ok=True)
                temp_path = None
                try:
                    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=self.state_dir, delete=False) as file:
                        temp_path = Path(file.name)
                        json.dump(records, file, ensure_ascii=True, separators=(",", ":"))
                    temp_path.replace(index)
                finally:
                    if temp_path is not None:
                        temp_path.unlink(missing_ok=True)
            return records

    def _result(self, record: dict[str, Any], include_all_messages: bool) -> dict[str, Any]:
        path = self._log_path(record["task_id"])
        all_messages = []
        head = bytearray()
        tail = bytearray()
        total_bytes = 0
        errors = list(record.get("errors", []))
        separator = b"\n\n[... truncated ...]\n\n"
        head_cap = (_MESSAGE_BYTES - len(separator)) // 2
        tail_cap = _MESSAGE_BYTES - len(separator) - head_cap
        full = bytearray()
        try:
            with path.open("rb") as file:
                for line in file:
                    event = _event(line)
                    if event is None:
                        continue
                    if include_all_messages:
                        all_messages.append(event)
                    item = event.get("item")
                    if not isinstance(item, dict) or item.get("type") != "agent_message":
                        continue
                    if event.get("type") != "item.completed" or not isinstance(item.get("text"), str):
                        continue
                    part = item["text"].encode("utf-8", "replace")
                    total_bytes += len(part)
                    if total_bytes <= _MESSAGE_BYTES:
                        full.extend(part)
                    head.extend(part[:max(0, head_cap - len(head))])
                    tail.extend(part[-tail_cap:])
                    del tail[:max(0, len(tail) - tail_cap)]
        except OSError as exc:
            if not isinstance(exc, FileNotFoundError) or record["status"] == "done":
                errors.append(_short(f"Could not read run log: {exc}", 200))

        truncated = total_bytes > _MESSAGE_BYTES
        if truncated:
            agent_messages = head.decode("utf-8", "ignore") + separator.decode() + tail.decode("utf-8", "ignore")
        else:
            agent_messages = full.decode("utf-8")
        success = record["status"] == "done" and bool(record["SESSION_ID"] and agent_messages)
        result = {
            "success": success, "SESSION_ID": record["SESSION_ID"], "agent_messages": agent_messages,
            "log_path": str(path), "changed_files": record["changed_files"],
            "quota": record["quota"], "exit_code": record["exit_code"],
        }
        if truncated:
            result["agent_messages_truncated"] = True
        if not success:
            reason = record["reason"] or (
                "Failed to get SESSION_ID from Codex." if not record["SESSION_ID"]
                else "Failed to get agent_messages from Codex."
            )
            result["error"] = "\n\n".join([reason, *errors])
        if include_all_messages:
            result["all_messages"] = all_messages
        return result

    def _shutdown(self) -> None:
        with self._process_lock:
            self._closing = True
            processes = tuple(self._processes.values())
        for process in processes:
            with suppress(Exception):
                process.kill_tree()
