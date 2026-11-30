from dataclasses import replace

from codexmcp.rollout_quota import TaskQuota
from codexmcp.watchdog import TaskWatchdog, WatchdogConfig, fingerprint_error, normalize_command
from codexmcp.win_job import JobActivitySample


CFG = WatchdogConfig()
QUOTA = TaskQuota(0, 0, None, None, None, False)
IDLE = JobActivitySample(active_processes=2)


def command(watchdog, now, text, *, error=None, event="item.completed", item_id="item_1"):
    return watchdog.on_json_event({
        "type": event,
        "item": {
            "type": "command_execution",
            "id": item_id,
            "command": text,
            "exit_code": None if event != "item.completed" else int(error is not None),
            "aggregated_output": error or "",
        },
    }, now)


def edit(watchdog, now, *paths, status="completed"):
    return watchdog.on_json_event({
        "type": "item.completed",
        "item": {
            "type": "file_change", "status": status,
            "changes": [{"path": path, "kind": "update"} for path in paths],
        },
    }, now)


def assert_abort(verdict, state, reason):
    assert verdict.should_abort
    assert verdict.abort_state == state
    assert reason in verdict.reason


def test_normalization_preserves_targets_and_groups_shell_wrappers():
    assert normalize_command('"pwsh.exe" -NoProfile -Command "uv run pytest -q tests/a.py"') == (
        normalize_command("uv  run pytest -v tests/a.py")
    )
    assert normalize_command("uv run pytest tests/a.py") != normalize_command("uv run pytest tests/b.py")
    assert normalize_command('rg "a  b"') != normalize_command('rg "a b"')


def test_error_fingerprint_ignores_line_numbers_and_ansi_but_preserves_diagnostics():
    assert fingerprint_error("a.py:1: \x1b[31mTypeError: bad value on line 3\x1b[0m") == (
        fingerprint_error("b.py:4: TypeError: bad value on line 7")
    )
    assert fingerprint_error("TypeError: bad value 1") != fingerprint_error("TypeError: bad value 2")
    assert fingerprint_error("  \n") == ""


def test_l1_third_consecutive_similar_failure_without_edits():
    watchdog = TaskWatchdog(CFG, 0)
    assert not command(watchdog, 1, "pytest -q tests/a.py", error="Error: first").should_abort
    assert not command(watchdog, 2, "pytest -v tests/a.py", error="Error: second").should_abort
    assert_abort(command(watchdog, 3, "pytest tests/a.py", error="Error: third"), "aborted_loop", "L1")


def test_l1_changed_fingerprint_after_edit_breaks_streak_during_normal_iteration():
    watchdog = TaskWatchdog(CFG, 0)
    for now in range(1, 4):
        edit(watchdog, now, "src/core.py")
        verdict = command(watchdog, now, "pytest tests/core.py", error=f"Error: defect {now}")
        assert not verdict.should_abort
        assert not verdict.warnings
    assert not command(watchdog, 4, "pytest tests/core.py").should_abort


def test_l1_edit_with_same_error_does_not_break_streak():
    watchdog = TaskWatchdog(CFG, 0)
    for now in (1, 2):
        edit(watchdog, now, "src/core.py")
        assert not command(watchdog, now, "pytest", error="Error: still broken").should_abort
    edit(watchdog, 3, "src/core.py")
    assert_abort(command(watchdog, 3, "pytest", error="Error: still broken"), "aborted_loop", "L1")


def test_l1_four_similar_failures_within_last_eight_commands():
    watchdog = TaskWatchdog(CFG, 0)
    for now in (1, 3, 5):
        assert not command(watchdog, now, "pytest", error="Error: defect").should_abort
        assert not command(watchdog, now + 1, "python check.py").should_abort
    assert_abort(command(watchdog, 8, "pytest -v", error="Error: defect"), "aborted_loop", "L1")


def test_l1_older_failure_and_different_targets_are_excluded_from_window():
    watchdog = TaskWatchdog(CFG, 0)
    for now in range(1, 10):
        if now in (1, 3, 6, 9):
            text, error = "pytest tests/a.py", "Error: defect A"
        else:
            text, error = f"python check_{now}.py", f"Error: defect {now}"
        assert not command(watchdog, now, text, error=error).should_abort


def test_l2_consecutive_same_error_across_different_commands_and_success_reset():
    watchdog = TaskWatchdog(CFG, 0)
    for now in (1, 2):
        assert not command(watchdog, now, f"pytest {now}.py", error="Error: dependency missing").should_abort
    assert not command(watchdog, 3, "python check.py").should_abort
    for now in (4, 5):
        assert not command(watchdog, now, f"pytest {now}.py", error="Error: dependency missing").should_abort
    verdict = command(watchdog, 6, "python -m unittest", error="Error: dependency missing")
    assert_abort(verdict, "aborted_loop", "L2")


def test_l2_empty_outputs_are_not_shared_error_fingerprints():
    watchdog = TaskWatchdog(CFG, 0)
    for now in range(1, 4):
        assert not command(watchdog, now, f"python {now}.py", error="").should_abort


def test_l3_warns_on_fourth_edit_failure_round_and_aborts_on_fifth():
    watchdog = TaskWatchdog(CFG, 0)
    for now in range(1, 6):
        edit(watchdog, now, "src/a.py" if now % 2 else "src/b.py")
        verdict = command(watchdog, now, f"python check_{now}.py", error=f"Error: defect {now}")
        if now < 4:
            assert not verdict.should_abort and not verdict.warnings
        elif now == 4:
            assert not verdict.should_abort and "L3" in verdict.warnings[0]
    assert_abort(verdict, "aborted_loop", "L3")


def test_l3_success_and_other_files_reset_rounds():
    for reset_with_success in (True, False):
        watchdog = TaskWatchdog(CFG, 0)
        for now in range(1, 4):
            edit(watchdog, now, "src/a.py", "src/b.py")
            command(watchdog, now, f"python check_{now}.py", error=f"Error: defect {now}")
        if reset_with_success:
            command(watchdog, 4, "python check.py")
        for now in range(5, 8):
            edit(watchdog, now, "src/a.py" if reset_with_success else "src/c.py")
            verdict = command(watchdog, now, f"python check_{now}.py", error=f"Error: defect {now}")
            assert not verdict.should_abort and not verdict.warnings


def test_l3_requires_an_applied_edit_for_each_round():
    watchdog = TaskWatchdog(CFG, 0)
    edit(watchdog, 1, "src/a.py")
    edit(watchdog, 1, "src/b.py")
    for now in range(2, 8):
        edit(watchdog, now, "src/c.py", status="failed")
        verdict = command(watchdog, now, f"python check_{now}.py", error=f"Error: defect {now}")
        assert not verdict.should_abort and not verdict.warnings


def test_l4_fifth_successful_read_trips_even_in_read_only_sandbox():
    for sandbox in ("workspace-write", "read-only"):
        watchdog = TaskWatchdog(CFG, 0, sandbox=sandbox)
        for now in range(1, 5):
            assert not command(watchdog, now, 'rg "a|b" src').should_abort
        assert_abort(command(watchdog, 5, 'rg "a|b" src'), "aborted_loop", "L4: repeated")


def test_l4_edit_restarts_reads_and_compound_or_writing_commands_do_not_count():
    watchdog = TaskWatchdog(CFG, 0)
    for now in range(1, 13):
        if now in (5, 9):
            edit(watchdog, now, "a.py")
        assert not command(watchdog, now, "Get-Content a.py").should_abort
    for text in ("rg x src > file", "cat a.py; python fix.py", "git diff --output=preview"):
        watchdog = TaskWatchdog(CFG, 0)
        for now in range(1, 9):
            assert not command(watchdog, now, text).should_abort


def test_l4_read_ratio_is_enforced_only_outside_read_only_sandbox():
    for sandbox in ("workspace-write", "danger-full-access", "read-only"):
        watchdog = TaskWatchdog(CFG, 0, sandbox=sandbox)
        command(watchdog, 1, "python build.py")
        for now in range(2, 8):
            assert not command(watchdog, now, f"cat source_{now}.py").should_abort
        verdict = command(watchdog, 8, "git status")
        if sandbox == "read-only":
            assert not verdict.should_abort
        else:
            assert_abort(verdict, "aborted_loop", "L4: read-only command ratio")


def test_l4_command_budget_counts_each_start_once_and_handles_completion_only():
    watchdog = TaskWatchdog(replace(CFG, max_commands=3), 0, sandbox="read-only")
    assert not command(watchdog, 1, "python one.py", event="item.started").should_abort
    assert not command(watchdog, 2, "python one.py", event="item.updated").should_abort
    assert not command(watchdog, 3, "python one.py").should_abort
    assert not command(watchdog, 4, "python two.py", item_id="item_2").should_abort
    verdict = command(watchdog, 5, "python three.py", event="item.started", item_id="item_3")
    assert_abort(verdict, "aborted_loop", "maximum command count")
    assert watchdog.on_tick(6, None, None) == verdict


def test_boot_deadline_and_first_progress():
    watchdog = TaskWatchdog(CFG, started_at=100)
    assert not watchdog.on_tick(144, IDLE, QUOTA).should_abort
    assert_abort(watchdog.on_tick(145, IDLE, QUOTA), "aborted_silence", "Boot")
    watchdog = TaskWatchdog(CFG, started_at=100)
    watchdog.on_json_event({"type": "thread.started", "thread_id": "example"}, 144)
    assert not watchdog.on_tick(145, IDLE, QUOTA).should_abort


def test_reconnect_deadline_is_from_first_retry_and_progress_recovers():
    for recovered in (False, True):
        watchdog = TaskWatchdog(CFG, 0)
        watchdog.on_json_event({"type": "thread.started"}, 1)
        watchdog.on_json_event({"type": "error", "message": "Reconnecting... 1/5 (stream reset)"}, 3)
        watchdog.on_json_event({"type": "error", "message": "Reconnecting... 2/5"}, 89)
        assert not watchdog.on_tick(92, IDLE, QUOTA).should_abort
        if recovered:
            watchdog.on_json_event({"type": "item.completed", "item": {"type": "reasoning"}}, 92)
            assert not watchdog.on_tick(93, IDLE, QUOTA).should_abort
        else:
            assert_abort(watchdog.on_tick(93, IDLE, QUOTA), "aborted_silence", "Reconnect")


def test_thinking_warns_once_and_only_aborts_when_rollout_stops_growing():
    watchdog = TaskWatchdog(CFG, 0)
    watchdog.on_json_event({"type": "turn.started"}, 1)
    assert not watchdog.on_tick(180, IDLE, QUOTA).warnings
    verdict = watchdog.on_tick(181, IDLE, QUOTA)
    assert not verdict.should_abort and "Thinking" in verdict.warnings[0]
    assert not watchdog.on_tick(360, IDLE, QUOTA).warnings
    growing = replace(QUOTA, rollout_recently_grew=True)
    assert not watchdog.on_tick(361, IDLE, growing).should_abort
    assert_abort(watchdog.on_tick(362, IDLE, QUOTA), "aborted_silence", "Thinking")


def test_thinking_warning_rearms_on_progress_and_turn_completion_ends_silence_checks():
    watchdog = TaskWatchdog(CFG, 0)
    watchdog.on_json_event({"type": "turn.started"}, 1)
    assert watchdog.on_tick(181, None, None).warnings
    watchdog.on_json_event({"type": "item.completed", "item": {"type": "reasoning"}}, 190)
    assert watchdog.on_tick(370, None, None).warnings
    watchdog.on_json_event({"type": "turn.completed"}, 371)
    assert not watchdog.on_tick(750, None, None).should_abort


def test_active_command_zero_growth_aborts_at_ninety_seconds():
    watchdog = TaskWatchdog(CFG, 0)
    command(watchdog, 5, "python long.py", event="item.started")
    watchdog.on_tick(5, IDLE, QUOTA)
    command(watchdog, 40, "python long.py", event="item.updated")
    assert not watchdog.on_tick(94, IDLE, QUOTA).should_abort
    assert_abort(watchdog.on_tick(95, IDLE, QUOTA), "aborted_silence", "no CPU or I/O growth")


def test_cpu_and_each_io_counter_independently_reset_active_idle_time():
    for field in ("user_time_100ns", "kernel_time_100ns", "read_bytes", "write_bytes", "other_bytes"):
        watchdog = TaskWatchdog(CFG, 0)
        command(watchdog, 1, "python long.py", event="item.started")
        watchdog.on_tick(1, IDLE, QUOTA)
        grown = replace(IDLE, **{field: 1})
        assert not watchdog.on_tick(91, grown, QUOTA).should_abort
        assert not watchdog.on_tick(180, grown, QUOTA).should_abort
        assert_abort(watchdog.on_tick(181, grown, QUOTA), "aborted_silence", "no CPU or I/O growth")


def test_active_deadline_applies_with_cpu_activity_and_parallel_commands():
    watchdog = TaskWatchdog(CFG, 0)
    command(watchdog, 1, "python first.py", event="item.started")
    command(watchdog, 251, "python second.py", event="item.started", item_id="item_2")
    assert not watchdog.on_tick(300, IDLE, QUOTA).should_abort
    assert_abort(watchdog.on_tick(301, replace(IDLE, read_bytes=5), QUOTA), "aborted_silence", "time limit")


def test_missing_sample_breaks_idle_streak_and_command_completion_clears_stage():
    watchdog = TaskWatchdog(CFG, 0)
    command(watchdog, 1, "python check.py", event="item.started")
    watchdog.on_tick(1, IDLE, QUOTA)
    watchdog.on_tick(45, None, QUOTA)
    assert not watchdog.on_tick(92, IDLE, QUOTA).should_abort
    command(watchdog, 93, "python check.py")
    assert not watchdog.on_tick(250, IDLE, QUOTA).should_abort


def test_total_runtime_aborts_even_while_rollout_grows():
    watchdog = TaskWatchdog(CFG, 0)
    watchdog.on_json_event({"type": "turn.started"}, 1)
    growing = replace(QUOTA, rollout_recently_grew=True)
    assert not watchdog.on_tick(899, IDLE, growing).should_abort
    assert_abort(watchdog.on_tick(900, IDLE, growing), "aborted_timeout", "Maximum task runtime")


def test_p0_explicit_rate_limit_precedes_percentage_limits():
    watchdog = TaskWatchdog(CFG, 0)
    quota = replace(QUOTA, rate_limit_reached_type="primary", delta_5h_used_pct=20)
    assert_abort(watchdog.on_tick(1, None, quota), "aborted_quota", "P0: rate limit reached (primary)")


def test_p1_task_quota_deltas_trip_independently_at_thresholds():
    for field, limit, window in (("delta_5h_used_pct", 15, "5h"), ("delta_7d_used_pct", 5, "7d")):
        watchdog = TaskWatchdog(CFG, 0)
        assert not watchdog.on_tick(1, None, replace(QUOTA, **{field: limit - 0.01})).should_abort
        assert_abort(watchdog.on_tick(2, None, replace(QUOTA, **{field: limit})), "aborted_quota", f"P1: task {window}")


def test_p2_account_floors_trip_independently_at_thresholds():
    for field, limit, window in (("account_5h_used_pct", 92, "5h"), ("account_7d_used_pct", 95, "7d")):
        watchdog = TaskWatchdog(CFG, 0)
        assert not watchdog.on_tick(1, None, replace(QUOTA, **{field: limit - 0.01})).should_abort
        assert_abort(watchdog.on_tick(2, None, replace(QUOTA, **{field: limit})), "aborted_quota", f"P2: account {window}")


def test_p3_weighted_turn_usage_accumulates_without_quota_snapshot():
    watchdog = TaskWatchdog(CFG, 0)
    usage = {"input_tokens": 200_000, "cached_input_tokens": 200_000, "output_tokens": 50_000}
    watchdog.on_json_event({"type": "turn.completed", "usage": usage}, 1)
    assert not watchdog.on_tick(1, None, None).should_abort
    watchdog.on_json_event({"type": "turn.started"}, 2)
    watchdog.on_json_event({"type": "turn.completed", "usage": {"output_tokens": 7_500}}, 3)
    assert_abort(watchdog.on_tick(3, None, None), "aborted_quota", "P3: weighted token")


def test_p3_rollout_totals_fire_during_turn_without_duplicate_accounting():
    watchdog = TaskWatchdog(CFG, 0)
    usage = {"output_tokens": 50_000}
    event = {"type": "event_msg", "payload": {"type": "token_count", "info": {"total_token_usage": usage}}}
    watchdog.on_json_event(event, 1)
    watchdog.on_json_event({"type": "turn.completed", "usage": usage}, 2)
    watchdog.on_json_event(event, 3)
    assert not watchdog.on_tick(3, None, QUOTA).should_abort
    watchdog.on_json_event({"type": "turn.started"}, 4)
    usage["output_tokens"] = 62_500
    watchdog.on_json_event(event, 5)
    assert_abort(watchdog.on_tick(5, None, QUOTA), "aborted_quota", "P3: weighted token")
