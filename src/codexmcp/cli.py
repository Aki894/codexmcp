"""Console entry point for the Codex MCP server and local utilities."""

import argparse
from collections.abc import Sequence
from dataclasses import asdict
import json

from .codex_launcher import resolve_codex_home
from .rollout_quota import read_account_preflight_quota


_PROFILES = {
    "mcp-luna": ("gpt-6-luna", "low"),
    "mcp-sol": ("gpt-6.2-sol", "medium"),
    "mcp-astra": ("gpt-6.2-astra", "high"),
    "mcp-terra": ("gpt-6.1-terra", "medium"),
    "astra-xhigh": ("gpt-6.2-astra", "xhigh"),
}
_PROFILE_TEMPLATE = """\
model = "{model}"
model_reasoning_effort = "{effort}"

[features]
multi_agent_v2 = false
plugins = false
apps = false
computer_use = false
goals = false
memories = false
daemon_auto_start = false

[memories]
generate_memories = false
use_memories = false

[mcp_servers.node_repl]
enabled = false
"""


def _print_quota() -> None:
    quota = read_account_preflight_quota()
    primary, secondary = (quota.primary, quota.secondary) if quota is not None else (None, None)
    print(json.dumps({
        "found": quota is not None,
        "recorded_at": quota.timestamp if quota is not None else None,
        "primary": asdict(primary) if primary is not None else None,
        "secondary": asdict(secondary) if secondary is not None else None,
        "max_used_percent": max(
            (window.used_percent for window in (primary, secondary) if window is not None),
            default=None,
        ),
        "tier": quota.tier if quota is not None else None,
        "rate_limit_reached_type": quota.rate_limit_reached_type if quota is not None else None,
    }, indent=2))


def _init_profiles(force: bool) -> None:
    directory = resolve_codex_home()
    directory.mkdir(parents=True, exist_ok=True)
    for name, (model, effort) in _PROFILES.items():
        path = directory / f"{name}.config.toml"
        try:
            with path.open("w" if force else "x", encoding="utf-8", newline="\n") as profile:
                profile.write(_PROFILE_TEMPLATE.format(model=model, effort=effort))
        except FileExistsError:
            print(f"Skipped {path}")
        else:
            print(f"Wrote {path}")


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--quota", action="store_true", help="Print the latest local quota snapshot.")
    action.add_argument("--init-profiles", action="store_true", help="Install five Codex MCP profiles.")
    parser.add_argument("--force", action="store_true", help="Overwrite existing profiles.")
    args = parser.parse_args(argv)
    if args.force and not args.init_profiles:
        parser.error("--force requires --init-profiles")
    if args.quota:
        _print_quota()
    elif args.init_profiles:
        _init_profiles(args.force)
    else:
        from .server import run

        run()


if __name__ == "__main__":
    main()
