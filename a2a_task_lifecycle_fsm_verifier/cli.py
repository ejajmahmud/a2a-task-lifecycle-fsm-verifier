"""CLI entrypoint for a2a-task-lifecycle-fsm-verifier."""
import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

from .core import A2AFsmError, verify_task_event_stream


def _demo_streams() -> List[List[Dict[str, Any]]]:
    return [
        [
            {"kind": "status-update", "taskId": "t-100", "contextId": "c-1", "state": "submitted"},
            {"kind": "status-update", "taskId": "t-100", "contextId": "c-1", "state": "working"},
            {"kind": "status-update", "taskId": "t-100", "contextId": "c-1", "state": "input-required"},
            {"kind": "status-update", "taskId": "t-100", "contextId": "c-1", "state": "working"},
            {
                "kind": "artifact-update",
                "taskId": "t-100",
                "contextId": "c-1",
                "artifactId": "summary",
                "append": False,
                "lastChunk": True,
                "parts": [{"type": "text", "text": "Done"}],
            },
            {"kind": "status-update", "taskId": "t-100", "contextId": "c-1", "state": "completed", "final": True},
        ],
        [
            {"kind": "status-update", "taskId": "t-200", "state": "submitted"},
            {"kind": "status-update", "taskId": "t-200", "state": "canceled", "final": True},
            {"kind": "status-update", "taskId": "t-200", "state": "working"},
        ],
    ]


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="a2a-task-lifecycle-fsm-verifier",
        description="Verify A2A task state transitions, artifact chunk integrity, and terminal-state immutability.",
    )
    parser.add_argument("--demo", action="store_true", help="Run built-in valid and invalid A2A task stream demos")
    parser.add_argument("--input", type=str, help="Path to JSON file with A2A event list or {events: [...]}")
    parser.add_argument("--json", action="store_true", help="Emit JSON output")
    args = parser.parse_args(argv)

    if args.demo:
        reports = [verify_task_event_stream(stream).to_dict() for stream in _demo_streams()]
        if args.json:
            print(json.dumps({"demo": True, "reports": reports}, indent=2))
        else:
            for idx, rep in enumerate(reports, start=1):
                print(
                    f"demo[{idx}] valid={rep['valid']} final_state={rep['final_state']} "
                    f"violations={len(rep['violations'])}"
                )
        return 0

    if not args.input:
        parser.error("Provide --input <path> or --demo")

    try:
        raw = json.loads(Path(args.input).read_text(encoding="utf-8"))
        events = raw["events"] if isinstance(raw, dict) and "events" in raw else raw
        report = verify_task_event_stream(events)
    except (OSError, json.JSONDecodeError, A2AFsmError) as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 2

    if args.json:
        print(json.dumps(report.to_dict(), indent=2))
    else:
        print(
            f"valid={report.valid} task_id={report.task_id} final_state={report.final_state} "
            f"violations={len(report.violations)}"
        )
        for v in report.violations:
            print(f"[{v.event_index}] {v.code}: {v.message}")
    return 0 if report.valid else 1


if __name__ == "__main__":
    raise SystemExit(main())
