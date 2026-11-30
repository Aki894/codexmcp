"""Read Codex rollout quota snapshots and attribute account usage to tasks."""

import json
import math
import os
import time
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from threading import RLock
from typing import Any

from .codex_launcher import resolve_codex_home


def find_rollout_file(
    thread_id: str,
    codex_home: str | Path | None = None,
    *,
    today: date | None = None,
) -> Path | None:
    """Find the newest rollout for a thread, including continuation files."""
    return _find_rollout(resolve_codex_home(codex_home) / "sessions", thread_id, today or date.today(), set())


def _find_rollout(
    sessions: Path, thread_id: str, today: date, retired: set[Path]
) -> Path | None:
    if not thread_id:
        return None

    def candidates(paths: Iterator[Path]) -> Iterator[tuple[str, bool, int, Path]]:
        for path in paths:
            prefix, match, suffix = path.stem.partition(thread_id)
            if not match or path in retired:
                continue
            try:
                modified = path.stat().st_mtime_ns
            except OSError:
                continue
            yield prefix, bool(suffix), modified, path

    for day in (today, today - timedelta(days=1)):
        directory = sessions / day.strftime("%Y") / day.strftime("%m") / day.strftime("%d")
        newest = max(candidates(directory.glob("rollout-*.jsonl")), default=None)
        if newest is not None:
            return newest[-1]
    newest = max(candidates(sessions.rglob("rollout-*.jsonl")), default=None)
    return newest[-1] if newest is not None else None


def _decode_line(line: bytes) -> dict[str, Any] | None:
    try:
        event = json.loads(line)
    except (ValueError, RecursionError):
        return None
    return event if isinstance(event, dict) else None


class RolloutTailer:
    """Read new, newline-terminated JSON objects from a thread's rollout."""

    def __init__(
        self,
        thread_id: str,
        codex_home: str | Path | None = None,
        *,
        recent_growth_seconds: float = 5.0,
    ) -> None:
        self.thread_id = thread_id
        self.sessions = resolve_codex_home(codex_home) / "sessions"
        self.path: Path | None = None
        self.offset = 0
        self.partial_buf = b""
        self._file_id: tuple[int, int] | None = None
        self._retired: set[Path] = set()
        self._last_growth: float | None = None
        self._recent_growth_seconds = recent_growth_seconds

    @property
    def rollout_recently_grew(self) -> bool:
        return (
            self._last_growth is not None
            and time.time() - self._last_growth <= self._recent_growth_seconds
        )

    def poll(self) -> list[dict[str, Any]]:
        """Drain the current file before reading a newly discovered continuation."""
        path = _find_rollout(self.sessions, self.thread_id, date.today(), self._retired)
        if path is None or path == self.path:
            return self._read_current()
        events = self._read_current()
        if self.path is not None:
            self._retired.add(self.path)
        self.path = path
        self.offset = 0
        self.partial_buf = b""
        self._file_id = None
        events.extend(self._read_current())
        return events

    def _read_current(self) -> list[dict[str, Any]]:
        if self.path is None:
            return []
        try:
            with self.path.open("rb") as rollout:
                stat = os.fstat(rollout.fileno())
                file_id = stat.st_dev, stat.st_ino
                if file_id != self._file_id or stat.st_size < self.offset:
                    self.offset = 0
                    self.partial_buf = b""
                    self._file_id = file_id
                rollout.seek(self.offset)
                data = rollout.read()
                self.offset = rollout.tell()
        except OSError:
            return []
        if not data:
            return []
        self._last_growth = stat.st_mtime
        *lines, self.partial_buf = (self.partial_buf + data).split(b"\n")
        return [event for line in lines if (event := _decode_line(line)) is not None]


@dataclass(frozen=True)
class QuotaWindow:
    used_percent: float
    resets_at: float


@dataclass(frozen=True)
class AccountPreflightQuota:
    timestamp: float
    window_5h: QuotaWindow | None
    window_7d: QuotaWindow | None
    rate_limit_reached_type: str | None
    expired: bool
    primary: QuotaWindow | None = None
    secondary: QuotaWindow | None = None
    tier: str | None = None

    @property
    def account_5h_used_pct(self) -> float | None:
        return self.window_5h.used_percent if self.window_5h is not None else None

    @property
    def account_7d_used_pct(self) -> float | None:
        return self.window_7d.used_percent if self.window_7d is not None else None


def _number(value: Any) -> float | None:
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        try:
            if math.isfinite(value):
                return float(value)
        except OverflowError:
            pass
    return None


def _parse_quota_window(candidate: Any) -> tuple[float, QuotaWindow] | None:
    if not isinstance(candidate, dict):
        return None
    minutes = _number(candidate.get("window_minutes"))
    used = _number(candidate.get("used_percent"))
    reset = _number(candidate.get("resets_at"))
    if minutes is None or used is None or reset is None or used < 0:
        return None
    return minutes, QuotaWindow(used, reset)


def _quota_windows(limits: Mapping[str, Any]) -> dict[str, QuotaWindow]:
    windows = {}
    for candidate in limits.values():
        parsed = _parse_quota_window(candidate)
        if parsed is None:
            continue
        minutes, window = parsed
        if 290 <= minutes <= 310:
            windows["5h"] = window
        elif 10050 <= minutes <= 10110:
            windows["7d"] = window
    return windows


def _reached_type(limits: Mapping[str, Any]) -> str | None:
    value = limits.get("rate_limit_reached_type")
    return value if isinstance(value, str) else None


def _token_event(event: dict[str, Any]) -> tuple[float, dict[str, Any]] | None:
    payload = event.get("payload")
    if event.get("type") != "event_msg" or not isinstance(payload, dict):
        return None
    if payload.get("type") != "token_count":
        return None
    timestamp = event.get("timestamp")
    if isinstance(timestamp, str):
        try:
            parsed = datetime.fromisoformat(timestamp)
            if parsed.tzinfo is not None:
                return parsed.timestamp(), payload
        except (ValueError, OverflowError, OSError):
            pass
    return None


def read_account_preflight_quota(
    codex_home: str | Path | None = None, *, now: float | None = None
) -> AccountPreflightQuota | None:
    """Return the latest dated account snapshot across sessions.

    A snapshot is expired when any window it contains has reached its reset time.
    """
    now = time.time() if now is None else now
    latest = None
    for path in sorted((resolve_codex_home(codex_home) / "sessions").rglob("rollout-*.jsonl")):
        try:
            with path.open("rb") as rollout:
                for line in rollout:
                    if not line.endswith(b"\n") or b"token_count" not in line:
                        continue
                    event = _decode_line(line)
                    parsed = _token_event(event) if event is not None else None
                    if parsed is None:
                        continue
                    timestamp, payload = parsed
                    if latest is not None and timestamp <= latest.timestamp:
                        continue
                    limits = payload.get("rate_limits")
                    if not isinstance(limits, dict) or not (windows := _quota_windows(limits)):
                        continue
                    primary = _parse_quota_window(limits.get("primary"))
                    secondary = _parse_quota_window(limits.get("secondary"))
                    tier = limits.get("plan_type")
                    latest = AccountPreflightQuota(
                        timestamp=timestamp,
                        window_5h=windows.get("5h"),
                        window_7d=windows.get("7d"),
                        rate_limit_reached_type=_reached_type(limits),
                        expired=any(window.resets_at <= now for window in windows.values()),
                        primary=primary[1] if primary is not None else None,
                        secondary=secondary[1] if secondary is not None else None,
                        tier=tier if isinstance(tier, str) else None,
                    )
        except OSError:
            continue
    return latest


_TOKEN_FIELDS = ("input_tokens", "cached_input_tokens", "output_tokens")


def _token_counts(usage: Mapping[str, Any]) -> tuple[float, float, float]:
    input_tokens, cached, output = (
        max(0.0, _number(usage.get(name)) or 0.0) for name in _TOKEN_FIELDS
    )
    return input_tokens, cached, output


def _weighted(input_tokens: float, cached: float, output: float) -> float:
    return max(0.0, input_tokens - cached) + 0.1 * cached + 4 * output


def compute_weighted_tokens(usage: Mapping[str, Any]) -> float:
    return _weighted(*_token_counts(usage))


@dataclass
class _WindowCounter:
    baseline: QuotaWindow
    current: QuotaWindow
    baseline_used: float
    peak_used: float
    completed: float = 0.0

    @property
    def total(self) -> float:
        return self.completed + self.peak_used - self.baseline_used

    def update(self, window: QuotaWindow) -> bool:
        if window.resets_at < self.current.resets_at:
            return False
        # After a reset the accounting baseline is zero. Compare against an
        # observed percentage so later resets can still be recognized.
        threshold = self.baseline.used_percent if self.baseline_used else self.peak_used
        if window.resets_at > self.baseline.resets_at + 60 and window.used_percent < threshold:
            self.completed = self.total
            self.baseline = window
            self.baseline_used = 0.0
            self.peak_used = window.used_percent
        else:
            self.peak_used = max(self.peak_used, window.used_percent)
        self.current = window
        return True


@dataclass(frozen=True)
class TaskQuota:
    delta_5h_used_pct: float
    delta_7d_used_pct: float
    account_5h_used_pct: float | None
    account_7d_used_pct: float | None
    rate_limit_reached_type: str | None
    rollout_recently_grew: bool


@dataclass
class _Task:
    tailer: RolloutTailer
    timestamp: float = float("-inf")
    counts: tuple[float, float, float] = (0.0, 0.0, 0.0)
    deltas: dict[str, float] = field(default_factory=lambda: {"5h": 0.0, "7d": 0.0})

    def update_tokens(self, timestamp: float, payload: dict[str, Any]) -> float:
        if timestamp < self.timestamp:
            return 0.0
        info = payload.get("info")
        usage = info.get("total_token_usage") if isinstance(info, dict) else None
        if not isinstance(usage, dict) or not any(name in usage for name in _TOKEN_FIELDS):
            return 0.0
        counts = _token_counts(usage)
        increments = tuple(current - previous for current, previous in zip(counts, self.counts))
        self.counts = counts
        self.timestamp = timestamp
        # A restarted cumulative counter begins a new token segment.
        return _weighted(*counts) if min(increments) < 0 else _weighted(*increments)


class QuotaTracker:
    """Track one account and attribute its quota increments to registered tasks.

    Poll once before starting/resuming work to establish baselines for existing
    rollout data. Each subsequent poll attributes its account increments using
    the tasks' weighted token increments from that poll.
    """

    def __init__(
        self,
        codex_home: str | Path | None = None,
        *,
        preflight: AccountPreflightQuota | None = None,
    ) -> None:
        self.codex_home = resolve_codex_home(codex_home)
        self._lock = RLock()
        self._tasks: dict[str, _Task] = {}
        self._windows: dict[str, _WindowCounter] = {}
        self._timestamp = float("-inf")
        self._rate_limit_reached_type: str | None = None
        if preflight is not None:
            self._timestamp = preflight.timestamp
            now = time.time()
            for key, window in (("5h", preflight.window_5h), ("7d", preflight.window_7d)):
                if window is not None and window.resets_at > now:
                    self._update_window(key, window)
            if self._windows and not preflight.expired:
                self._rate_limit_reached_type = preflight.rate_limit_reached_type

    def register_task(self, task_id: str, thread_id: str | None = None) -> None:
        """Start tracking a task; its ID can also serve as the rollout thread ID."""
        with self._lock:
            thread_id = task_id if thread_id is None else thread_id
            if not thread_id:
                raise ValueError("thread_id must not be empty")
            existing = self._tasks.get(task_id)
            if existing is None:
                self._tasks[task_id] = _Task(RolloutTailer(thread_id, self.codex_home))
            elif existing.tailer.thread_id != thread_id:
                raise ValueError(f"task {task_id!r} already tracks another thread")

    def finish_task(self, task_id: str) -> TaskQuota:
        """Collect final usage and stop tracking this task."""
        with self._lock:
            result = self.poll()[task_id]
            del self._tasks[task_id]
            return result

    def poll(self) -> dict[str, TaskQuota]:
        """Return cumulative task deltas and the current account state."""
        with self._lock:
            weights = {}
            snapshots = []
            previous = {key: counter.total for key, counter in self._windows.items()}
            for task_id, task in self._tasks.items():
                weights[task_id] = 0.0
                for event in task.tailer.poll():
                    parsed = _token_event(event)
                    if parsed is None:
                        continue
                    timestamp, payload = parsed
                    weights[task_id] += task.update_tokens(timestamp, payload)
                    limits = payload.get("rate_limits")
                    if isinstance(limits, dict):
                        snapshots.append((timestamp, limits))
            for timestamp, limits in sorted(snapshots, key=lambda entry: entry[0]):
                self._update_account(timestamp, limits)

            total_weight = sum(weights.values())
            increments = {
                key: max(0.0, counter.total - previous.get(key, 0.0))
                for key, counter in self._windows.items()
            }
            for task_id, task in self._tasks.items():
                share = 0.0
                if len(self._tasks) == 1:
                    share = 1.0
                elif total_weight > 0:
                    share = weights[task_id] / total_weight
                for key, increment in increments.items():
                    task.deltas[key] += increment * share
            return {task_id: self._task_quota(task) for task_id, task in self._tasks.items()}

    def _update_account(self, timestamp: float, limits: dict[str, Any]) -> None:
        if timestamp <= self._timestamp:
            return
        windows = _quota_windows(limits)
        accepted = [self._update_window(key, window) for key, window in windows.items()]
        if (accepted and not any(accepted)) or (not windows and "rate_limit_reached_type" not in limits):
            return
        self._timestamp = timestamp
        self._rate_limit_reached_type = _reached_type(limits)

    def _update_window(self, key: str, window: QuotaWindow) -> bool:
        counter = self._windows.get(key)
        if counter is not None:
            return counter.update(window)
        used = window.used_percent
        self._windows[key] = _WindowCounter(window, window, used, used)
        return True

    def _task_quota(self, task: _Task) -> TaskQuota:
        window_5h = self._windows.get("5h")
        window_7d = self._windows.get("7d")
        return TaskQuota(
            delta_5h_used_pct=task.deltas["5h"],
            delta_7d_used_pct=task.deltas["7d"],
            account_5h_used_pct=window_5h.current.used_percent if window_5h else None,
            account_7d_used_pct=window_7d.current.used_percent if window_7d else None,
            rate_limit_reached_type=self._rate_limit_reached_type,
            rollout_recently_grew=task.tailer.rollout_recently_grew,
        )


_singleton: QuotaTracker | None = None
_singleton_lock = RLock()


def get_quota_tracker() -> QuotaTracker:
    """Get the process-wide tracker using the default Codex home."""
    global _singleton
    with _singleton_lock:
        if _singleton is None:
            _singleton = QuotaTracker()
        return _singleton
