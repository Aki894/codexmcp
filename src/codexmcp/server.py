"""Async FastMCP entry points for Codex CLI tasks."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
import math
import os
from pathlib import Path
from typing import Annotated, Any, Literal

from mcp.server.fastmcp import FastMCP
from pydantic import Field

from .codex_launcher import profile_exists
from .task_manager import TaskManager
from .watchdog import WatchdogConfig


task_manager = TaskManager()


@asynccontextmanager
async def _lifespan(_server: FastMCP) -> AsyncIterator[None]:
    await task_manager.warm_preflight()
    yield


mcp = FastMCP("Codex MCP Server-from guda.studio", lifespan=_lifespan)

Sandbox = Literal["read-only", "workspace-write", "danger-full-access"]
Prompt = Annotated[str, "Instruction for Codex."]
Workspace = Annotated[Path, "Working directory for Codex."]
Session = Annotated[str, "Session ID to resume. Leave empty to start a new session."]
Model = Annotated[str, "Set only when the user explicitly requests a model."]
Profile = Annotated[str, "Codex configuration profile. Leave empty to use the server default."]
Images = Annotated[list[Path], Field(description="Image files to attach to the prompt.")]
PositiveSeconds = Annotated[float, Field(gt=0, allow_inf_nan=False)]
NonnegativeSeconds = Annotated[float, Field(ge=0, allow_inf_nan=False)]
QuotaDelta = Annotated[float, Field(gt=0, le=100, allow_inf_nan=False)]


def _quota_default(name: str, default: float) -> float:
    try:
        value = float(os.getenv(name, str(default)))
    except ValueError:
        return default
    return value if math.isfinite(value) and 0 < value <= 100 else default


_DEFAULT_5H = _quota_default("CODEXMCP_MAX_5H_DELTA_PCT", 15.0)
_DEFAULT_7D = _quota_default("CODEXMCP_MAX_7D_DELTA_PCT", 5.0)


async def _start(
    prompt: str, cd: Path, sandbox: Sandbox, session_id: str, skip_git_repo_check: bool,
    image: list[Path], model: str, yolo: bool, profile: str,
    config: WatchdogConfig, initial_wait_sec: float = 0,
) -> dict[str, Any]:
    if not profile:
        default_profile = os.getenv("CODEXMCP_DEFAULT_PROFILE", "")
        if profile_exists(default_profile, task_manager.codex_home):
            profile = default_profile
    return await task_manager.start(
        prompt, cd, sandbox=sandbox, session_id=session_id.strip() or None,
        skip_git_repo_check=skip_git_repo_check, image=image, model=model or None, yolo=yolo,
        profile=profile or None,
        config=config, initial_wait_sec=initial_wait_sec,
    )


@mcp.tool(
    description="Run Codex and wait for the result. Long runs can continue as background tasks.",
    meta={"version": "0.0.0", "author": "guda.studio"},
)
async def codex(
    PROMPT: Prompt,
    cd: Workspace,
    sandbox: Sandbox = "read-only",
    SESSION_ID: Session = "",
    skip_git_repo_check: bool = True,
    return_all_messages: bool = False,
    image: Images = [],
    model: Model = "",
    yolo: bool = False,
    profile: Profile = "",
    sync_timeout_sec: NonnegativeSeconds = 120,
    promote_on_timeout: bool = True,
) -> dict[str, Any]:
    config = WatchdogConfig(max_5h_quota_delta_pct=_DEFAULT_5H, max_7d_quota_delta_pct=_DEFAULT_7D)
    started = await _start(
        PROMPT, cd, sandbox, SESSION_ID, skip_git_repo_check, image, model, yolo, profile, config,
    )
    if started["status"] == "quota_exhausted":
        return {**started, "success": False, "error": "Codex account quota is exhausted."}

    task_id = started["task_id"]
    if not await task_manager.wait(task_id, sync_timeout_sec):
        if promote_on_timeout:
            current = await task_manager.status(task_id, wait_seconds=0)
            if current["result"] is None:
                return {
                    "status": "promoted_to_async", "task_id": task_id, "SESSION_ID": current["SESSION_ID"],
                    "next_action_hint": "Use codex_status to follow this task.",
                }
            if not return_all_messages:
                return current["result"]
        else:
            await task_manager.cancel(task_id, reason="sync_timeout")
    finished = await task_manager.status(task_id, wait_seconds=0, include_all_messages=return_all_messages)
    return finished["result"]


@mcp.tool(description="Start a background Codex task with runtime, command, and quota limits.")
async def codex_start(
    PROMPT: Prompt,
    cd: Workspace,
    sandbox: Sandbox = "read-only",
    SESSION_ID: Session = "",
    skip_git_repo_check: bool = True,
    image: Images = [],
    model: Model = "",
    yolo: bool = False,
    profile: Profile = "",
    max_runtime_sec: PositiveSeconds = 900,
    max_5h_quota_delta_pct: QuotaDelta = _DEFAULT_5H,
    max_7d_quota_delta_pct: QuotaDelta = _DEFAULT_7D,
    max_commands: Annotated[int, Field(gt=0)] = 40,
    initial_wait_sec: NonnegativeSeconds = 0,
) -> dict[str, Any]:
    config = WatchdogConfig(
        max_runtime_sec=max_runtime_sec, max_5h_quota_delta_pct=max_5h_quota_delta_pct,
        max_7d_quota_delta_pct=max_7d_quota_delta_pct, max_commands=max_commands,
    )
    return await _start(
        PROMPT, cd, sandbox, SESSION_ID, skip_git_repo_check, image, model, yolo, profile,
        config, initial_wait_sec,
    )


@mcp.tool(description="List tasks or poll one task. Pass next_cursor back as cursor to read new events.")
async def codex_status(
    task_id: str | None = None,
    wait_seconds: NonnegativeSeconds = 25,
    cursor: int | None = None,
    include_all_messages: bool = False,
) -> dict[str, Any]:
    return await task_manager.status(task_id, wait_seconds, cursor, include_all_messages)


@mcp.tool(description="Stop a task and return its session, changed files, and final quota deltas.")
async def codex_cancel(task_id: str, reason: str = "user_requested") -> dict[str, Any]:
    return await task_manager.cancel(task_id, reason)


def run() -> None:
    """Start the MCP server over stdio transport."""
    mcp.run(transport="stdio")
