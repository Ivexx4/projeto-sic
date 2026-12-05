#!/usr/bin/env python3
"""Reproduce the clean-start proof and save machine-readable evidence."""
from __future__ import annotations

import json
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "evidence" / "clean-start-proof"
COMMANDS = [
    ["docker", "compose", "down", "-v"],
    ["docker", "run", "--rm", "-v", f"{ROOT}:/work", "-w", "/work",
     "python:3.12-slim", "python", "scripts/make_token.py", "--force"],
    ["docker", "compose", "up", "-d", "--build"],
    ["docker", "compose", "--profile", "run", "run", "--rm", "simulator",
     "--heat-minutes", "10", "--speedup", "4"],
    ["docker", "compose", "--profile", "tools", "run", "--rm", "verify", "--seed", "2026", "--json"],
]


def run(command: list[str], output: Path | None = None, show_output: bool = True) -> subprocess.CompletedProcess[str]:
    print("$ " + subprocess.list2cmdline(command), flush=True)
    result = subprocess.run(command, cwd=ROOT, text=True, capture_output=True, check=False)
    combined = result.stdout + result.stderr
    if output is not None:
        output.write_text(combined, encoding="utf-8", newline="\n")
    if combined and show_output:
        print(combined, end="" if combined.endswith("\n") else "\n", flush=True)
    elif not show_output:
        print("Token helper completed; its secret output was suppressed.", flush=True)
    if result.returncode:
        raise subprocess.CalledProcessError(result.returncode, command, result.stdout, result.stderr)
    return result


def save_verify(stdout: str) -> None:
    decoder = json.JSONDecoder()
    for index, char in enumerate(stdout):
        if char != "[":
            continue
        try:
            value, end = decoder.raw_decode(stdout[index:])
        except json.JSONDecodeError:
            continue
        if isinstance(value, list) and value and all(isinstance(item, dict) and "id" in item for item in value):
            (OUT / "verify.json").write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")
            return
    raise RuntimeError("Could not extract the verifier JSON output.")


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    commands_text = "\n".join(subprocess.list2cmdline(command) for command in COMMANDS) + "\n"
    (OUT / "commands.txt").write_text(commands_text, encoding="utf-8", newline="\n")

    for index, command in enumerate(COMMANDS[:-1]):
        output = OUT / "simulator.txt" if index == 3 else None
        run(command, output=output, show_output=index != 1)
    verified = run(COMMANDS[-1], output=OUT / "verify-output.txt")
    save_verify(verified.stdout)
    time.sleep(35)
    run(["docker", "compose", "ps", "-a"], OUT / "docker-compose-ps.txt")
    for service in ("scoring-engine", "telegraf-ingest", "webhook", "influxdb3-core", "alarms-init"):
        run(["docker", "compose", "logs", "--no-color", service], OUT / f"logs_{service}.txt")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except subprocess.CalledProcessError as exc:
        print(f"Command failed with exit code {exc.returncode}: {exc.cmd}", file=sys.stderr)
        raise SystemExit(exc.returncode)
