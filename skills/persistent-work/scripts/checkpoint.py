#!/usr/bin/env python3
"""Create and validate portable persistent-work checkpoints (Python stdlib only)."""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


DEFAULT_PATH = Path(".codex/persistent-work.json")
STATUSES = {"active", "waiting", "complete"}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def make_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    init = subparsers.add_parser("init", help="create a new checkpoint without overwriting one")
    init.add_argument("--path", type=Path, default=DEFAULT_PATH)
    init.add_argument("--goal", required=True, help="the concrete outcome")
    init.add_argument("--check", action="append", required=True, help="observable success check; repeat as needed")
    init.add_argument("--non-goal", action="append", default=[], help="explicit out-of-scope boundary to prevent drift; repeat as needed")
    init.add_argument("--constraint", action="append", default=[], help="scope, permission, resource, or deadline constraint")
    init.add_argument("--stop", action="append", default=[], help="condition for stopping or waiting")

    validate = subparsers.add_parser("validate", help="validate a checkpoint's schema and required fields")
    validate.add_argument("path", type=Path, nargs="?", default=DEFAULT_PATH)

    touch = subparsers.add_parser("touch", help="refresh updated_at after a checkpoint edit")
    touch.add_argument("path", type=Path, nargs="?", default=DEFAULT_PATH)

    show = subparsers.add_parser("show", help="validate and print a checkpoint")
    show.add_argument("path", type=Path, nargs="?", default=DEFAULT_PATH)
    return parser


def validate_data(data: Any) -> list[str]:
    errors: list[str] = []
    if not isinstance(data, dict):
        return ["root must be a JSON object"]

    required = {
        "schema_version": int,
        "goal": str,
        "success_checks": list,
        "constraints": list,
        "stop_conditions": list,
        "status": str,
        "completed": list,
        "current_state": str,
        "evidence": list,
        "next_action": str,
        "open_questions": list,
        "updated_at": str,
    }
    for key, expected in required.items():
        if key not in data:
            errors.append(f"missing required field: {key}")
        elif not isinstance(data[key], expected) or (key == "schema_version" and isinstance(data[key], bool)):
            errors.append(f"{key} must be {expected.__name__}")

    if errors:
        return errors

    if data["schema_version"] != 1:
        errors.append("schema_version must be 1")
    if not data["goal"].strip():
        errors.append("goal must not be empty")
    if not data["success_checks"] or not all(isinstance(x, str) and x.strip() for x in data["success_checks"]):
        errors.append("success_checks must contain at least one non-empty string")
    for key in ("constraints", "stop_conditions", "open_questions"):
        if not all(isinstance(x, str) and x.strip() for x in data[key]):
            errors.append(f"{key} must contain only non-empty strings")
    if "non_goals" in data:
        if not isinstance(data["non_goals"], list) or not all(isinstance(x, str) and x.strip() for x in data["non_goals"]):
            errors.append("non_goals must be a list of non-empty strings")
    if data["status"] not in STATUSES:
        errors.append("status must be active, waiting, or complete")
    for index, entry in enumerate(data["completed"]):
        if not isinstance(entry, dict) or not isinstance(entry.get("step"), str) or not entry["step"].strip() or not isinstance(entry.get("result"), str) or not entry["result"].strip():
            errors.append(f"completed[{index}] must have non-empty string fields 'step' and 'result'")
    for index, entry in enumerate(data["evidence"]):
        if not isinstance(entry, dict) or not isinstance(entry.get("description"), str) or not entry["description"].strip() or not isinstance(entry.get("source"), str) or not entry["source"].strip():
            errors.append(f"evidence[{index}] must have non-empty string fields 'description' and 'source'")
    if data["status"] == "active" and not data["next_action"].strip():
        errors.append("next_action must not be empty while status is active")
    if data["status"] == "complete" and data["next_action"].strip():
        errors.append("next_action must be empty when status is complete")
    try:
        timestamp = data["updated_at"]
        parsed = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            errors.append("updated_at must include a timezone")
    except (ValueError, AttributeError):
        errors.append("updated_at must be an ISO-8601 timestamp with a timezone")
    return errors


def load_json(path: Path) -> Any:
    try:
        with path.open("r", encoding="utf-8") as handle:
            return json.load(handle)
    except FileNotFoundError as exc:
        raise ValueError(f"checkpoint not found: {path}") from exc
    except json.JSONDecodeError as exc:
        raise ValueError(f"invalid JSON at line {exc.lineno}, column {exc.colno}: {exc.msg}") from exc


def main() -> int:
    args = make_parser().parse_args()

    if args.command == "init":
        path: Path = args.path
        data = {
            "schema_version": 1,
            "goal": args.goal.strip(),
            "success_checks": [item.strip() for item in args.check],
            "non_goals": [item.strip() for item in args.non_goal],
            "constraints": [item.strip() for item in args.constraint],
            "stop_conditions": [item.strip() for item in args.stop],
            "status": "active",
            "completed": [],
            "current_state": "",
            "evidence": [],
            "next_action": "Inspect the current state and choose the next useful action.",
            "open_questions": [],
            "updated_at": utc_now(),
        }
        errors = validate_data(data)
        if errors:
            print("\n".join(errors), file=sys.stderr)
            return 2
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            with path.open("x", encoding="utf-8", newline="\n") as handle:
                json.dump(data, handle, ensure_ascii=False, indent=2)
                handle.write("\n")
        except FileExistsError:
            print(f"refusing to overwrite existing checkpoint: {path}", file=sys.stderr)
            return 2
        print(f"created {path}")
        return 0

    path = args.path
    try:
        data = load_json(path)
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    errors = validate_data(data)
    if errors:
        print("Checkpoint invalid:", file=sys.stderr)
        for error in errors:
            print(f"- {error}", file=sys.stderr)
        return 2
    if args.command == "show":
        print(json.dumps(data, ensure_ascii=False, indent=2))
    elif args.command == "touch":
        data["updated_at"] = utc_now()
        fd, temp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
        try:
            with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
                json.dump(data, handle, ensure_ascii=False, indent=2)
                handle.write("\n")
            os.replace(temp_name, path)
        except Exception:
            try:
                os.unlink(temp_name)
            except OSError:
                pass
            raise
        print(f"updated timestamp: {path}")
    else:
        print(f"valid checkpoint: {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
