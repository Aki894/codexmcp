"""Resolve the Codex CLI and build argv for prompts delivered through stdin."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from datetime import date, datetime, time
from functools import lru_cache
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tomllib


_WINDOWS = os.name == "nt"
_CODEX_JS = Path("@openai", "codex", "bin", "codex.js")
_BARE_KEY = re.compile(r"[A-Za-z0-9_-]+\Z")


@lru_cache(maxsize=1)
def _npm_global_root(npm: str) -> Path | None:
    try:
        result = subprocess.run(
            [npm, "root", "-g"], capture_output=True, text=True, encoding="utf-8",
            errors="replace", check=True, timeout=5,
            creationflags=subprocess.CREATE_NO_WINDOW if _WINDOWS else 0,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    root = result.stdout.strip()
    return Path(root) if root else None


def resolve_codex_base_cmd() -> list[str]:
    """Prefer the npm JavaScript entry point on Windows to bypass the cmd shim."""
    if _WINDOWS:
        js_override = os.environ.get("CODEX_JS_PATH")
        if js_override:
            js_path = Path(js_override).expanduser().resolve()
            if js_path.is_file():
                return [shutil.which("node.exe") or "node.exe", str(js_path)]

        shim = shutil.which("codex.cmd")
        if shim:
            js_path = Path(shim).resolve().parent / "node_modules" / _CODEX_JS
            if js_path.is_file():
                return [shutil.which("node.exe") or "node.exe", str(js_path)]

        npm = shutil.which("npm.cmd") or shutil.which("npm")
        if npm:
            root = _npm_global_root(npm)
            if root is not None:
                js_path = root / _CODEX_JS
                if js_path.is_file():
                    return [shutil.which("node.exe") or "node.exe", str(js_path.resolve())]

    return [shutil.which("codex") or "codex"]


def _toml_string(value: str) -> str:
    return json.dumps(value, ensure_ascii=False).replace("\x7f", "\\u007f")


def _toml_key(key: str) -> str:
    return key if _BARE_KEY.fullmatch(key) else _toml_string(key)


def _toml_literal(value: object) -> str:
    if isinstance(value, str):
        return _toml_string(value)
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return repr(value)
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if isinstance(value, list):
        return "[" + ", ".join(_toml_literal(item) for item in value) + "]"
    if isinstance(value, dict):
        entries = (f"{_toml_key(key)} = {_toml_literal(item)}" for key, item in value.items())
        return "{" + ", ".join(entries) + "}"
    raise TypeError(f"Unsupported TOML value type: {type(value).__name__}")


def _flatten_profile(table: dict, prefix: str = "") -> Iterator[tuple[str, str]]:
    for key, value in table.items():
        path = prefix + _toml_key(key)
        if isinstance(value, dict) and value:
            yield from _flatten_profile(value, path + ".")
        else:
            yield path, _toml_literal(value)


def load_profile_overrides(
    profile: str, codex_home: str | os.PathLike[str] | None = None, *, model: str | None = None,
) -> dict[str, str]:
    """Return flattened TOML assignments from a V2 profile or its legacy table."""
    if not profile:
        return {}
    if any(char in profile for char in "/\\:"):
        raise ValueError("Expected a profile name without a directory or drive")

    home = codex_home if codex_home is not None else os.environ.get("CODEX_HOME")
    directory = Path(home).expanduser() if home else Path.home() / ".codex"
    try:
        with (directory / f"{profile}.config.toml").open("rb") as file:
            table = tomllib.load(file)
    except FileNotFoundError:
        try:
            with (directory / "config.toml").open("rb") as file:
                table = tomllib.load(file).get("profiles", {}).get(profile, {})
        except FileNotFoundError:
            return {}
    if model:
        table.pop("model", None)
    return dict(_flatten_profile(table))


def build_codex_command(
    *,
    cd: str | os.PathLike[str] | None = None,
    sandbox: str = "read-only",
    session_id: str | None = None,
    profile: str | None = None,
    model: str | None = None,
    image: Sequence[str | os.PathLike[str]] = (),
    skip_git_repo_check: bool = True,
    yolo: bool = False,
    codex_home: str | os.PathLike[str] | None = None,
) -> list[str]:
    """Build argv. Pass the prompt via stdin and use cd as the subprocess cwd on resume."""
    command = [*resolve_codex_base_cmd(), "exec"]
    if session_id:
        command.append("resume")
    command.append("--json")

    sandbox = "danger-full-access" if yolo else sandbox
    if session_id:
        if profile:
            for key, value in load_profile_overrides(profile, codex_home, model=model).items():
                if key == "sandbox_mode" or (yolo and key == "approval_policy"):
                    continue
                command.extend(["-c", f"{key}={value}"])
        command.extend(["-c", f"sandbox_mode={_toml_string(sandbox)}"])
    else:
        command.extend(["--sandbox", sandbox])
        if cd is not None:
            command.extend(["--cd", os.fspath(cd)])
        if profile:
            command.extend(["--profile", profile])

    if yolo:
        command.extend(["-c", 'approval_policy="never"'])
    if skip_git_repo_check:
        command.append("--skip-git-repo-check")
    if model:
        command.extend(["--model", model])
    for path in image:
        command.extend(["--image", os.fspath(path)])
    if session_id:
        command.append(session_id)
    command.append("-")
    return command
