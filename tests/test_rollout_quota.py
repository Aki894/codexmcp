import json
import os
from datetime import date, datetime, timedelta, timezone

import pytest

from codexmcp import rollout_quota
from codexmcp.rollout_quota import (
    QuotaTracker,
    RolloutTailer,
    compute_weighted_tokens,
    find_rollout_file,
    get_quota_tracker,
    read_account_preflight_quota,
)


DAY = date(2026, 11, 30)
START = datetime(2026, 11, 30, 12, tzinfo=timezone.utc)
RESET_5H = int(START.timestamp()) + 18_000
RESET_7D = int(START.timestamp()) + 604_800


def rollout_path(home, thread_id, *, day=DAY, suffix=""):
    directory = home / "sessions" / day.strftime("%Y/%m/%d")
    directory.mkdir(parents=True, exist_ok=True)
    return directory / f"rollout-{day.isoformat()}T12-00-00-{thread_id}{suffix}.jsonl"


def line(event):
    return (json.dumps(event, ensure_ascii=False) + "\n").encode("utf-8")


def append(path, *events):
    with path.open("ab") as stream:
        stream.writelines(line(event) for event in events)


def window(used, reset, minutes):
    return {"used_percent": used, "resets_at": reset, "window_minutes": minutes}


def usage(input_tokens, cached=0, output=0):
    return {"input_tokens": input_tokens, "cached_input_tokens": cached, "output_tokens": output}


def token_event(second, *, limits=None, total=None):
    return {
        "type": "event_msg",
        "timestamp": (START + timedelta(seconds=second)).isoformat(),
        "payload": {
            "type": "token_count",
            "info": {"total_token_usage": total} if total is not None else None,
            "rate_limits": limits,
        },
    }


@pytest.fixture(autouse=True)
def local_calendar(monkeypatch):
    class LocalDate(date):
        @classmethod
        def today(cls):
            return DAY

    monkeypatch.setattr(rollout_quota, "date", LocalDate)


def test_tailer_waits_for_newline_and_skips_bad_json(tmp_path, monkeypatch):
    monkeypatch.setenv("CODEX_HOME", str(tmp_path))
    path = rollout_path(tmp_path, "thread")
    tailer = RolloutTailer("thread")
    assert tailer.poll() == []

    encoded = line({"message": "配额"})
    split = encoded.index("配".encode()) + 1
    path.write_bytes(encoded[:split])
    assert tailer.poll() == []
    assert tailer.offset == split
    assert tailer.partial_buf == encoded[:split]

    with path.open("ab") as stream:
        stream.write(encoded[split:-1])
    assert tailer.poll() == []
    with path.open("ab") as stream:
        stream.write(b"\n{broken}\n\xff\n[]\n" + line({"next": 1}))
    assert tailer.poll() == [{"message": "配额"}, {"next": 1}]
    assert tailer.offset == path.stat().st_size
    assert tailer.partial_buf == b""
    assert tailer.poll() == []


def test_tailer_finds_yesterday_and_switches_across_day_and_to_continuation(tmp_path):
    yesterday = rollout_path(tmp_path, "thread", day=DAY - timedelta(days=1))
    append(yesterday, {"event": 1})
    tailer = RolloutTailer("thread", tmp_path)
    assert tailer.poll() == [{"event": 1}]
    assert tailer.path == yesterday

    today = rollout_path(tmp_path, "thread")
    append(yesterday, {"event": 2})
    append(today, {"event": 3})
    assert tailer.poll() == [{"event": 2}, {"event": 3}]
    assert tailer.path == today

    with today.open("ab") as stream:
        stream.write(b'{"incomplete":')
    assert tailer.poll() == []
    continuation = rollout_path(tmp_path, "thread", suffix="_new")
    append(continuation, {"event": 4})
    # Even a later append to the base rollout does not outrank its continuation.
    os.utime(today, (START.timestamp() + 10, START.timestamp() + 10))
    os.utime(continuation, (START.timestamp(), START.timestamp()))
    assert tailer.poll() == [{"event": 4}]
    assert tailer.path == continuation
    assert tailer.partial_buf == b""
    append(today, {"event": 5})
    assert tailer.poll() == []


def test_rollout_lookup_recurses_after_recent_dates_miss(tmp_path):
    archive = rollout_path(tmp_path, "literal[1]", day=DAY - timedelta(days=5))
    append(archive, {"found": True})
    append(rollout_path(tmp_path, "literal1"), {"found": False})
    assert find_rollout_file("literal[1]", tmp_path) == archive
    assert find_rollout_file("missing", tmp_path) is None


def test_tracker_normalizes_windows_by_minutes_and_preserves_metadata(tmp_path, monkeypatch):
    monkeypatch.setattr(rollout_quota.time, "time", START.timestamp)
    path = rollout_path(tmp_path, "thread")
    tracker = QuotaTracker(tmp_path)
    tracker.register_task("task", "thread")

    append(path, token_event(0, limits={"primary": window(30, RESET_5H, 299), "secondary": None}))
    os.utime(path, (START.timestamp(), START.timestamp()))
    initial = tracker.poll()["task"]
    assert initial.account_5h_used_pct == 30
    assert initial.account_7d_used_pct is None
    assert initial.delta_5h_used_pct == 0
    assert initial.rollout_recently_grew

    append(path, token_event(1, limits={
        "primary": window(8, RESET_7D, 10079),
        "secondary": window(33, RESET_5H, 299),
        "other": window(99, RESET_5H, 1440),
        "rate_limit_reached_type": "primary_rate_limit",
    }))
    os.utime(path, (START.timestamp() - 6, START.timestamp() - 6))
    current = tracker.poll()["task"]
    assert current.account_5h_used_pct == 33
    assert current.account_7d_used_pct == 8
    assert current.delta_5h_used_pct == 3
    assert current.delta_7d_used_pct == 0
    assert current.rate_limit_reached_type == "primary_rate_limit"
    assert not current.rollout_recently_grew

    append(path, token_event(2, limits={"primary": window(34, RESET_5H, 310), "secondary": None}))
    final = tracker.finish_task("task")
    assert final.delta_5h_used_pct == 4
    assert final.account_7d_used_pct == 8
    assert final.rate_limit_reached_type is None
    assert tracker.poll() == {}


def test_tracker_accumulates_across_rollovers_and_ignores_stale_snapshots(tmp_path):
    path = rollout_path(tmp_path, "thread")
    tracker = QuotaTracker(tmp_path)
    tracker.register_task("thread")
    next_reset = RESET_5H + 18_000

    def snapshot(second, used, reset):
        return token_event(second, limits={"primary": window(used, reset, 300)})

    append(path, snapshot(0, 40, RESET_5H), snapshot(1, 48, RESET_5H))
    assert tracker.poll()["thread"].delta_5h_used_pct == 8
    append(path, snapshot(5, 3, next_reset))
    assert tracker.poll()["thread"].delta_5h_used_pct == 11
    append(
        path,
        snapshot(2, 95, RESET_5H),
        snapshot(6, 99, RESET_5H),
        snapshot(7, 7, next_reset),
        snapshot(8, 98, RESET_5H),
    )
    after_oscillation = tracker.poll()["thread"]
    assert after_oscillation.delta_5h_used_pct == 15
    assert after_oscillation.account_5h_used_pct == 7

    append(path, snapshot(9, 4, next_reset + 18_000))
    assert tracker.poll()["thread"].delta_5h_used_pct == 19
    append(path, snapshot(8, 88, next_reset + 18_000))
    assert tracker.poll()["thread"].account_5h_used_pct == 4


def test_preflight_uses_latest_event_across_rollouts_and_checks_expiry(tmp_path):
    assert read_account_preflight_quota(tmp_path) is None
    older_file = rollout_path(tmp_path, "older", day=DAY - timedelta(days=1))
    newer_file = rollout_path(tmp_path, "newer")
    append(newer_file, token_event(0, limits={"primary": window(10, RESET_5H, 300)}))
    append(older_file, token_event(1, limits={
        "primary": window(20, RESET_7D, 10079),
        "secondary": window(30, RESET_5H, 299),
        "rate_limit_reached_type": "primary_rate_limit",
    }))
    append(newer_file, token_event(2, total=usage(500)))
    with newer_file.open("ab") as stream:
        stream.write(line(token_event(3, limits={"primary": window(99, RESET_5H, 300)}))[:-1])

    snapshot = read_account_preflight_quota(tmp_path, now=RESET_5H - 1)
    assert snapshot is not None
    assert snapshot.timestamp == START.timestamp() + 1
    assert snapshot.account_5h_used_pct == 30
    assert snapshot.account_7d_used_pct == 20
    assert snapshot.rate_limit_reached_type == "primary_rate_limit"
    assert not snapshot.expired

    expired = read_account_preflight_quota(tmp_path, now=RESET_5H)
    assert expired is not None and expired.expired


def test_tracker_uses_unexpired_preflight_for_first_task_snapshot(tmp_path, monkeypatch):
    monkeypatch.setattr(rollout_quota.time, "time", START.timestamp)
    historic = rollout_path(tmp_path, "prior")
    append(historic, token_event(0, limits={"primary": window(10, RESET_5H, 300)}))
    tracker = QuotaTracker(tmp_path, preflight=read_account_preflight_quota(tmp_path))
    tracker.register_task("task")
    append(rollout_path(tmp_path, "task"), token_event(1, limits={
        "primary": window(12, RESET_5H, 300),
    }))
    assert tracker.poll()["task"].delta_5h_used_pct == 2


def test_tracker_splits_each_poll_by_new_weighted_tokens(tmp_path):
    first = rollout_path(tmp_path, "first")
    second = rollout_path(tmp_path, "second")
    tracker = QuotaTracker(tmp_path)
    tracker.register_task("first")
    tracker.register_task("second")

    def limits(short, long):
        return {"primary": window(short, RESET_5H, 300), "secondary": window(long, RESET_7D, 10080)}

    append(first, token_event(0, limits=limits(20, 5), total=usage(1000, 500)))
    append(second, token_event(1, limits=limits(20, 5), total=usage(40)))
    assert tracker.poll()["first"].delta_5h_used_pct == 0

    append(first, token_event(2, limits=limits(27, 7), total=usage(1100, 600, 5)))
    append(second, token_event(3, limits=limits(30, 10), total=usage(110)))
    result = tracker.poll()
    assert result["first"].delta_5h_used_pct == pytest.approx(3)
    assert result["second"].delta_5h_used_pct == pytest.approx(7)
    assert result["first"].delta_7d_used_pct == pytest.approx(1.5)
    assert result["second"].delta_7d_used_pct == pytest.approx(3.5)
    assert result["first"].account_5h_used_pct == result["second"].account_5h_used_pct == 30

    append(second, token_event(4, limits=limits(32, 10), total=usage(120)))
    result = tracker.poll()
    assert result["first"].delta_5h_used_pct == pytest.approx(3)
    assert result["second"].delta_5h_used_pct == pytest.approx(9)


def test_weighted_tokens_discount_cache_and_clamp_uncached_inputs():
    assert compute_weighted_tokens(usage(100, 80, 10)) == pytest.approx(68)
    assert compute_weighted_tokens(usage(2, 10, 1)) == pytest.approx(5)
    assert compute_weighted_tokens({}) == 0


def test_tracker_singleton_resolves_default_codex_home(tmp_path, monkeypatch):
    monkeypatch.setattr(rollout_quota, "_singleton", None)
    monkeypatch.setenv("CODEX_HOME", str(tmp_path))
    shared = get_quota_tracker()
    assert shared is get_quota_tracker()
    assert shared.codex_home == tmp_path
    assert shared is not QuotaTracker()
