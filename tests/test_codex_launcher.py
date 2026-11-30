import json
from types import SimpleNamespace
import tomllib

import pytest

from codexmcp import codex_launcher


@pytest.fixture
def base_cmd(monkeypatch):
    command = ["node.exe", "cli.js"]
    monkeypatch.setattr(codex_launcher, "resolve_codex_base_cmd", lambda: command)
    return command


@pytest.mark.parametrize("yolo", [False, True])
def test_build_exec_uses_cli_flags_and_stdin(base_cmd, tmp_path, yolo):
    cd = tmp_path / "directory with spaces"
    image = cd / "screen.png"
    command = codex_launcher.build_codex_command(
        cd=cd, sandbox="workspace-write", profile="work", model="explicit",
        image=[image], yolo=yolo,
    )

    expected = [
        *base_cmd, "exec", "--json", "--sandbox", "danger-full-access" if yolo else "workspace-write",
        "--cd", str(cd), "--profile", "work",
    ]
    if yolo:
        expected.extend(["-c", 'approval_policy="never"'])
    assert command == [*expected, "--skip-git-repo-check", "--model", "explicit", "--image", str(image), "-"]


@pytest.mark.parametrize("yolo", [False, True])
def test_build_resume_inlines_profile_and_keeps_explicit_options(base_cmd, tmp_path, yolo):
    (tmp_path / "work.config.toml").write_text(
        'model = "from-profile"\nsandbox_mode = "read-only"\napproval_policy = "on-request"\n'
        '[features]\nexample = true\n', encoding="utf-8",
    )
    image = tmp_path / "screen.png"
    command = codex_launcher.build_codex_command(
        cd=tmp_path, sandbox="workspace-write", session_id="session-id", profile="work",
        model="explicit", image=[image], skip_git_repo_check=False, yolo=yolo, codex_home=tmp_path,
    )

    expected = [*base_cmd, "exec", "resume", "--json"]
    if yolo:
        expected.extend(["-c", "features.example=true", "-c", 'sandbox_mode="danger-full-access"',
                         "-c", 'approval_policy="never"'])
    else:
        expected.extend(["-c", 'approval_policy="on-request"', "-c", "features.example=true",
                         "-c", 'sandbox_mode="workspace-write"'])
    assert command == [*expected, "--model", "explicit", "--image", str(image), "session-id", "-"]


def test_load_profile_prefers_v2_and_preserves_toml_types(tmp_path, monkeypatch):
    monkeypatch.setenv("CODEX_HOME", str(tmp_path))
    (tmp_path / "config.toml").write_text('[profiles.work]\nmodel = "legacy"\n', encoding="utf-8")
    source = '''
model = "profile-model"
enabled = true
count = 2
ratio = 1.25
date = 2026-11-30
items = ["one", 2, {"a.b" = "three"}]

[nested."dotted.key"]
model = "nested-model"
name = "测试\\nquoted\\\""

[empty]
'''
    (tmp_path / "work.config.toml").write_text(source, encoding="utf-8")

    overrides = codex_launcher.load_profile_overrides("work")
    assert overrides["model"] == '"profile-model"'
    assert overrides['nested."dotted.key".model'] == '"nested-model"'
    assert overrides['nested."dotted.key".name'] == json.dumps('测试\nquoted"', ensure_ascii=False)
    restored = tomllib.loads("\n".join(f"{key} = {value}" for key, value in overrides.items()))
    assert restored == tomllib.loads(source)

    with_model = codex_launcher.load_profile_overrides("work", tmp_path, model="explicit")
    assert with_model == {key: value for key, value in overrides.items() if key != "model"}


def test_load_profile_falls_back_to_legacy_table(tmp_path):
    (tmp_path / "config.toml").write_text(
        '[profiles.work]\nmodel = "legacy"\n[profiles.work.features]\nexample = false\n'
        '[profiles.other]\nmodel = "other"\n', encoding="utf-8",
    )
    assert codex_launcher.load_profile_overrides("work", tmp_path) == {
        "model": '"legacy"', "features.example": "false",
    }
    assert codex_launcher.load_profile_overrides("missing", tmp_path) == {}


def test_resolve_windows_prefers_override_then_shim_then_cached_npm_root(tmp_path, monkeypatch):
    monkeypatch.setattr(codex_launcher, "_WINDOWS", True)
    monkeypatch.setattr(codex_launcher.subprocess, "CREATE_NO_WINDOW", 0x08000000, raising=False)
    override = tmp_path / "override.js"
    override.touch()
    monkeypatch.setenv("CODEX_JS_PATH", str(override))
    shim = tmp_path / "shims" / "codex.cmd"
    shim_js = shim.parent / "node_modules" / "@openai" / "codex" / "bin" / "codex.js"
    shim_js.parent.mkdir(parents=True)
    shim_js.touch()
    npm_root = tmp_path / "npm-modules"
    npm_js = npm_root / "@openai" / "codex" / "bin" / "codex.js"
    npm_js.parent.mkdir(parents=True)
    npm_js.touch()
    executables = {"codex.cmd": str(shim), "codex": str(shim), "npm.cmd": "npm.cmd", "node.exe": "node.exe"}
    monkeypatch.setattr(codex_launcher.shutil, "which", executables.get)

    npm_calls = []

    def run(args, **kwargs):
        npm_calls.append(args)
        return SimpleNamespace(stdout=f"{npm_root}\n")

    monkeypatch.setattr(codex_launcher.subprocess, "run", run)
    codex_launcher._npm_global_root.cache_clear()
    try:
        assert codex_launcher.resolve_codex_base_cmd() == ["node.exe", str(override)]
        monkeypatch.delenv("CODEX_JS_PATH")
        assert codex_launcher.resolve_codex_base_cmd() == ["node.exe", str(shim_js)]
        assert npm_calls == []

        shim_js.unlink()
        assert codex_launcher.resolve_codex_base_cmd() == ["node.exe", str(npm_js)]
        assert codex_launcher.resolve_codex_base_cmd() == ["node.exe", str(npm_js)]
        npm_js.unlink()
        assert codex_launcher.resolve_codex_base_cmd() == [str(shim)]
        assert npm_calls == [["npm.cmd", "root", "-g"]]
    finally:
        codex_launcher._npm_global_root.cache_clear()
