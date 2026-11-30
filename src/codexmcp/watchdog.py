"""Track loop, resource, and liveness limits for one Codex task."""

from __future__ import annotations

from collections import Counter, deque
from collections.abc import Mapping
from dataclasses import dataclass
import posixpath
import re
from typing import Any

from .rollout_quota import TaskQuota, compute_weighted_tokens
from .win_job import JobActivitySample


@dataclass(frozen=True)
class WatchdogConfig:
    boot_timeout_sec: float = 45
    think_warn_sec: float = 180
    think_abort_sec: float = 360
    reconnect_abort_sec: float = 90
    active_cmd_idle_cpu_abort_sec: float = 90
    active_cmd_hard_cap_sec: float = 300
    max_runtime_sec: float = 900
    max_commands: int = 40
    max_5h_quota_delta_pct: float = 15.0
    max_7d_quota_delta_pct: float = 5.0
    account_5h_floor_pct: float = 92.0
    account_7d_floor_pct: float = 95.0
    max_weighted_tokens: int = 250_000


@dataclass(frozen=True)
class WatchdogVerdict:
    should_abort: bool = False
    abort_state: str | None = None
    reason: str | None = None
    warnings: tuple[str, ...] = ()


_OK = WatchdogVerdict()
_HISTORY_SIZE = 8
_READ_ONLY_MIN = 7
_PROGRESS_EVENTS = {
    "thread.started", "turn.started", "turn.completed", "turn.failed",
    "item.started", "item.updated", "item.completed",
}
_RECONNECT = re.compile(r"^Reconnecting\.\.\.\s+\d+/\d+", re.IGNORECASE)
_SHELL = re.compile(
    r'^"?(?:[^"\s]*[/\\]|(?<=")[^"]*[/\\])?(?:pwsh|powershell|bash|sh|zsh|cmd)(?:\.exe)?"?\s+',
    re.IGNORECASE,
)
_SHELL_SWITCH = re.compile(r"(?:^|\s)(?:-command|-c|-lc|/c)\s+", re.IGNORECASE)
_QUOTED = r'''"(?:\\.|[^"\\])*"|'[^']*' '''.strip()
_WORD = re.compile(_QUOTED + r'''|[^\s"']+''')
_ANSI = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
_LOCATION = re.compile(r"(?<=\S):\d+(?::\d+)?(?=[:\s]|$)|\bline \d+\b", re.IGNORECASE)
_DIAGNOSTIC = re.compile(r"(?:\b[\w.]*?(?:error|exception)\b\s*:|\bfatal\s*:)", re.IGNORECASE)
_READ_ONLY = {
    "cat", "type", "get-content", "ls", "dir", "get-childitem", "gci",
    "pwd", "get-location", "get-item", "head", "tail", "wc", "rg",
    "grep", "select-string", "test-path", "where", "where.exe", "which",
}
_READ_ONLY_GIT = {"status", "diff", "log", "show", "ls-files", "rev-parse"}
_SIMILARITY_FLAGS = {"-q", "-v", "-qq", "-vv", "--quiet", "--verbose"}


def _command_body(command: str) -> str:
    command = command.strip()
    shell = _SHELL.match(command)
    if shell:
        switch = _SHELL_SWITCH.search(command, shell.end() - 1)
        if switch:
            command = command[switch.end():].strip()
            if len(command) >= 2 and command[0] == command[-1] and command[0] in "\"'":
                command = command[1:-1]
    return command


def normalize_command(command: str) -> str:
    """Group equivalent shell wrappers and common verbosity-only retries."""
    words = _WORD.findall(_command_body(command))
    if not words:
        return ""
    executable, *args = words
    # These switches are presentation-only for pytest, but may be semantic elsewhere.
    if executable in {"pytest", "pytest.exe"} or (
        executable in {"python", "python.exe", "python3", "uv"}
        and args[:2] in (["-m", "pytest"], ["run", "pytest"])
    ):
        args = [arg for arg in args if arg not in _SIMILARITY_FLAGS]
    return " ".join([executable, *args])


def fingerprint_error(output: str) -> str:
    """Use the diagnostic text while ignoring ANSI styling and line positions."""
    lines = [line.strip() for line in _ANSI.sub("", output).splitlines() if line.strip()]
    if not lines:
        return ""
    diagnostic = lines[-1]
    for line in reversed(lines):
        match = _DIAGNOSTIC.search(line)
        if match:
            diagnostic = line[match.start():]
            break
    return " ".join(_LOCATION.sub(":#", diagnostic).split()).casefold()


def _read_only_command(command: str) -> bool:
    body = _command_body(command)
    # Require a simple call. Quoted search patterns may contain shell operators.
    unquoted = re.sub(_QUOTED, "", body)
    if re.search(r"[;&|<>\r\n(){}]", unquoted) or any(char in body for char in "$`"):
        return False
    words = [word.strip("\"'").casefold() for word in _WORD.findall(body)]
    if not words:
        return False
    executable, *args = words
    if executable in {"git", "git.exe"}:
        return bool(args and args[0] in _READ_ONLY_GIT and not any(
            arg in {"--ext-diff", "--textconv"} or arg.startswith("--output") for arg in args
        ))
    return executable in _READ_ONLY and not any(arg.startswith("--pre") for arg in args)


@dataclass(frozen=True)
class _CommandResult:
    command: str
    failed: bool


class TaskWatchdog:
    """Consume task events and job snapshots on the caller's monotonic clock.

    Send JSON events in stream order. Optional rollout token events must contain
    task-scoped cumulative totals. Warnings are emitted once per occurrence and
    an abort verdict stays latched for the rest of the task.
    """

    def __init__(self, cfg: WatchdogConfig, started_at: float, sandbox: str = "workspace-write"):
        self.cfg = cfg
        self.started_at = started_at
        self.sandbox = sandbox
        self._abort_verdict: WatchdogVerdict | None = None
        self._last_progress: float | None = None
        self._reconnecting_since: float | None = None
        self._thinking_warned = False
        self._turn_finished = False
        self._active_commands: dict[str, float] = {}
        self._command_count = 0
        self._last_sample: tuple[float, JobActivitySample] | None = None
        self._idle_since: float | None = None
        self._turn_tokens = 0.0
        self._rollout_tokens = 0.0

        self._history: deque[_CommandResult] = deque(maxlen=_HISTORY_SIZE)
        self._last_failed_command: str | None = None
        self._last_error = ""
        self._command_streak = 0
        self._error_streak = 0
        self._edited_since_failure = False
        self._pending_edits: set[str] = set()
        self._oscillation_paths: set[str] = set()
        self._oscillation_rounds = 0
        self._repeated_reads: Counter[str] = Counter()
        self._recent_reads: deque[bool] = deque(maxlen=_HISTORY_SIZE)

    def _abort(self, state: str, reason: str) -> WatchdogVerdict:
        self._abort_verdict = WatchdogVerdict(True, state, reason)
        return self._abort_verdict

    def on_json_event(self, ev: Mapping[str, Any], now: float) -> WatchdogVerdict:
        if self._abort_verdict is not None:
            return self._abort_verdict
        event_type = ev.get("type")
        if event_type == "event_msg":
            payload = ev.get("payload")
            if isinstance(payload, Mapping) and payload.get("type") == "token_count":
                info = payload.get("info")
                usage = info.get("total_token_usage") if isinstance(info, Mapping) else None
                if isinstance(usage, Mapping):
                    self._rollout_tokens = max(self._rollout_tokens, compute_weighted_tokens(usage))
            return _OK
        if event_type == "error":
            message = ev.get("message")
            if isinstance(message, str) and _RECONNECT.match(message) and self._reconnecting_since is None:
                self._reconnecting_since = now
            return _OK
        if event_type not in _PROGRESS_EVENTS:
            return _OK

        self._last_progress = now
        self._reconnecting_since = None
        self._thinking_warned = False
        if event_type in {"turn.completed", "turn.failed"}:
            self._turn_finished = True
            usage = ev.get("usage")
            if event_type == "turn.completed" and isinstance(usage, Mapping):
                self._turn_tokens += compute_weighted_tokens(usage)
        elif event_type == "turn.started":
            self._turn_finished = False

        item = ev.get("item")
        if not isinstance(item, Mapping):
            return _OK
        if item.get("type") == "command_execution":
            return self._command_event(event_type, item, now)
        if item.get("type") == "file_change" and event_type == "item.completed":
            self._file_change(item)
        return _OK

    def _command_event(self, event_type: str, item: Mapping[str, Any], now: float) -> WatchdogVerdict:
        item_id = item.get("id") or ""
        if event_type in {"item.started", "item.updated"}:
            if item_id in self._active_commands:
                return _OK
            if not self._active_commands:
                self._idle_since = None
            self._active_commands[item_id] = now
            return self._count_command()
        if event_type != "item.completed":
            return _OK

        if self._active_commands.pop(item_id, None) is None:
            verdict = self._count_command()
            if verdict.should_abort:
                return verdict
        command = item.get("command") or ""
        status = item.get("status")
        exit_code = item.get("exit_code")
        failed = status == "failed" or (exit_code is not None and exit_code != 0)
        succeeded = not failed and (exit_code == 0 or status == "completed")
        normalized = normalize_command(command)
        self._history.append(_CommandResult(normalized, failed))
        is_read = succeeded and _read_only_command(command)
        self._recent_reads.append(is_read)

        if failed:
            return self._command_failed(normalized, item.get("aggregated_output") or "")
        if succeeded:
            self._last_failed_command = None
            self._last_error = ""
            self._command_streak = self._error_streak = 0
            self._edited_since_failure = False
            self._pending_edits.clear()
            self._oscillation_paths.clear()
            self._oscillation_rounds = 0
        if is_read:
            exact = " ".join(_WORD.findall(_command_body(command)))
            self._repeated_reads[exact] += 1
            if self._repeated_reads[exact] >= 5:
                return self._abort("aborted_loop", "L4: repeated successful read-only command (5)")
        if (self.sandbox != "read-only" and len(self._recent_reads) == _HISTORY_SIZE
                and sum(self._recent_reads) >= _READ_ONLY_MIN):
            return self._abort("aborted_loop", "L4: read-only command ratio (at least 7 of 8)")
        return _OK

    def _count_command(self) -> WatchdogVerdict:
        self._command_count += 1
        if self._command_count >= self.cfg.max_commands:
            return self._abort("aborted_loop", "L4: maximum command count reached")
        return _OK

    def _file_change(self, item: Mapping[str, Any]) -> None:
        if item.get("status") == "failed":
            return
        paths = {
            posixpath.normpath(path.replace("\\", "/"))
            for change in item.get("changes") or ()
            if isinstance(change, Mapping) and isinstance(path := change.get("path"), str) and path
        }
        if not paths:
            return
        self._edited_since_failure = True
        self._repeated_reads.clear()
        self._recent_reads.clear()
        self._pending_edits.update(paths)
        if len(self._oscillation_paths | self._pending_edits) > 2:
            self._oscillation_paths.clear()
            self._oscillation_rounds = 0

    def _command_failed(self, command: str, output: str) -> WatchdogVerdict:
        error = fingerprint_error(output)
        edit_changed_error = self._edited_since_failure and error != self._last_error
        if command == self._last_failed_command and not edit_changed_error:
            self._command_streak += 1
        else:
            self._command_streak = 1
        self._error_streak = self._error_streak + 1 if error and error == self._last_error else 1
        self._last_failed_command = command
        self._last_error = error
        self._edited_since_failure = False

        recent_failures = sum(result.failed and result.command == command for result in self._history)
        if command and (self._command_streak >= 3 or recent_failures >= 4):
            return self._abort("aborted_loop", "L1: similar command failures")
        if error and self._error_streak >= 3:
            return self._abort("aborted_loop", "L2: repeated error fingerprint")
        if self._pending_edits:
            if len(self._pending_edits) <= 2:
                self._oscillation_paths.update(self._pending_edits)
                self._oscillation_rounds += 1
            self._pending_edits.clear()
            if self._oscillation_rounds == 5:
                return self._abort("aborted_loop", "L3: edit-failure oscillation (5 rounds)")
            if self._oscillation_rounds == 4:
                return WatchdogVerdict(warnings=("L3: edit-failure oscillation (4 rounds)",))
        return _OK

    def on_tick(
        self, now: float, job_sample: JobActivitySample | None, quota_state: TaskQuota | None,
    ) -> WatchdogVerdict:
        if self._abort_verdict is not None:
            return self._abort_verdict
        if now - self.started_at >= self.cfg.max_runtime_sec:
            return self._abort("aborted_timeout", "Maximum task runtime reached")
        quota_reason = self._quota_reason(quota_state)
        if quota_reason:
            return self._abort("aborted_quota", quota_reason)

        self._sample_activity(now, job_sample)
        if self._turn_finished:
            return _OK
        if self._reconnecting_since is not None:
            if now - self._reconnecting_since >= self.cfg.reconnect_abort_sec:
                return self._abort("aborted_silence", "Reconnect timeout")
            return _OK
        if self._last_progress is None:
            if now - self.started_at >= self.cfg.boot_timeout_sec:
                return self._abort("aborted_silence", "Boot timeout")
            return _OK
        if self._active_commands:
            oldest_start = min(self._active_commands.values())
            if now - oldest_start >= self.cfg.active_cmd_hard_cap_sec:
                return self._abort("aborted_silence", "Active command exceeded its time limit")
            if self._idle_since is not None and (
                now - max(oldest_start, self._idle_since) >= self.cfg.active_cmd_idle_cpu_abort_sec
            ):
                return self._abort("aborted_silence", "Active command has no CPU or I/O growth")
            return _OK

        elapsed = now - self._last_progress
        if elapsed >= self.cfg.think_abort_sec and not (quota_state and quota_state.rollout_recently_grew):
            return self._abort("aborted_silence", "Thinking timeout without rollout growth")
        if elapsed >= self.cfg.think_warn_sec and not self._thinking_warned:
            self._thinking_warned = True
            return WatchdogVerdict(warnings=("Thinking without a JSON progress event",))
        return _OK

    def _quota_reason(self, quota: TaskQuota | None) -> str | None:
        if quota is not None:
            if quota.rate_limit_reached_type:
                return f"P0: rate limit reached ({quota.rate_limit_reached_type})"
            for window, used, limit in (
                ("5h", quota.delta_5h_used_pct, self.cfg.max_5h_quota_delta_pct),
                ("7d", quota.delta_7d_used_pct, self.cfg.max_7d_quota_delta_pct),
            ):
                if used >= limit:
                    return f"P1: task {window} quota delta reached its limit"
            for window, used, limit in (
                ("5h", quota.account_5h_used_pct, self.cfg.account_5h_floor_pct),
                ("7d", quota.account_7d_used_pct, self.cfg.account_7d_floor_pct),
            ):
                if used is not None and used >= limit:
                    return f"P2: account {window} usage reached its limit"
        if max(self._turn_tokens, self._rollout_tokens) >= self.cfg.max_weighted_tokens:
            return "P3: weighted token limit reached"
        return None

    def _sample_activity(self, now: float, sample: JobActivitySample | None) -> None:
        previous = self._last_sample
        self._last_sample = (now, sample) if sample is not None else None
        if (sample is None or not sample.has_activity_counters or previous is None
                or not previous[1].has_activity_counters or not self._active_commands):
            self._idle_since = None
            return
        previous_at, old = previous
        if (
            sample.cpu_time_100ns != old.cpu_time_100ns or sample.read_bytes != old.read_bytes
            or sample.write_bytes != old.write_bytes or sample.other_bytes != old.other_bytes
        ):
            self._idle_since = None
        elif self._idle_since is None:
            self._idle_since = previous_at
