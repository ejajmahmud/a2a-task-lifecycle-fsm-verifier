"""Core state machine and artifact chunk verifier for Agent-to-Agent (A2A) tasks."""
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple


VALID_STATES: Set[str] = {
    "submitted",
    "working",
    "input-required",
    "completed",
    "failed",
    "canceled",
    "rejected",
}

TERMINAL_STATES: Set[str] = {"completed", "failed", "canceled", "rejected"}
INITIAL_STATES: Set[str] = {"submitted", "working", "rejected"}

VALID_TRANSITIONS: Dict[str, Set[str]] = {
    "submitted": {"submitted", "working", "input-required", "completed", "failed", "canceled", "rejected"},
    "working": {"working", "input-required", "completed", "failed", "canceled"},
    "input-required": {"input-required", "working", "completed", "failed", "canceled"},
    "completed": set(),
    "failed": set(),
    "canceled": set(),
    "rejected": set(),
}


class A2AFsmError(ValueError):
    """Raised when an A2A event stream cannot be parsed."""


@dataclass(frozen=True)
class FsmViolation:
    """Single A2A lifecycle or artifact chunk violation."""

    code: str
    event_index: int
    message: str

    def to_dict(self) -> Dict[str, Any]:
        return {"code": self.code, "event_index": self.event_index, "message": self.message}


@dataclass
class ArtifactState:
    """Accumulated state for a single A2A task artifact stream."""

    artifact_id: str
    chunks_received: int = 0
    sealed: bool = False
    parts: List[Any] = field(default_factory=list)


@dataclass(frozen=True)
class TaskFsmReport:
    """Verification report for an A2A task event sequence."""

    valid: bool
    task_id: Optional[str]
    final_state: Optional[str]
    is_terminal: bool
    events_processed: int
    assembled_artifacts: Dict[str, List[Any]] = field(default_factory=dict)
    violations: List[FsmViolation] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "valid": self.valid,
            "task_id": self.task_id,
            "final_state": self.final_state,
            "is_terminal": self.is_terminal,
            "events_processed": self.events_processed,
            "assembled_artifacts": dict(self.assembled_artifacts),
            "violations": [v.to_dict() for v in self.violations],
        }


class A2ATaskVerifier:
    """Stateful verifier for an individual A2A task lifecycle and artifact stream."""

    def __init__(self, expected_task_id: Optional[str] = None) -> None:
        self.task_id: Optional[str] = expected_task_id
        self.context_id: Optional[str] = None
        self.state: Optional[str] = None
        self.events_processed: int = 0
        self.artifacts: Dict[str, ArtifactState] = {}
        self.violations: List[FsmViolation] = []

    def apply(self, event: Dict[str, Any]) -> None:
        if not isinstance(event, dict):
            raise A2AFsmError("each A2A event must be a dictionary")

        idx = self.events_processed
        self.events_processed += 1

        ev_task_id = event.get("taskId")
        if not isinstance(ev_task_id, str) or not ev_task_id.strip():
            self.violations.append(FsmViolation("MISSING_TASK_ID", idx, "Event is missing non-empty taskId"))
        elif self.task_id is None:
            self.task_id = ev_task_id
        elif ev_task_id != self.task_id:
            self.violations.append(
                FsmViolation("TASK_ID_MISMATCH", idx, f"Expected taskId '{self.task_id}', got '{ev_task_id}'")
            )

        ev_ctx = event.get("contextId")
        if isinstance(ev_ctx, str) and ev_ctx:
            if self.context_id is None:
                self.context_id = ev_ctx
            elif ev_ctx != self.context_id:
                self.violations.append(
                    FsmViolation(
                        "CONTEXT_ID_MISMATCH",
                        idx,
                        f"Expected contextId '{self.context_id}', got '{ev_ctx}'",
                    )
                )

        if self.state in TERMINAL_STATES:
            self.violations.append(
                FsmViolation(
                    "TERMINAL_STATE_MUTATION",
                    idx,
                    f"Task already in terminal state '{self.state}'; further events are forbidden",
                )
            )
            return

        kind = event.get("kind")
        if kind == "status-update":
            self._handle_status_update(idx, event)
        elif kind == "artifact-update":
            self._handle_artifact_update(idx, event)
        else:
            self.violations.append(
                FsmViolation("UNKNOWN_EVENT_KIND", idx, f"Unsupported A2A event kind '{kind}'")
            )

    def _handle_status_update(self, idx: int, event: Dict[str, Any]) -> None:
        next_state = event.get("state")
        if not isinstance(next_state, str) or next_state not in VALID_STATES:
            self.violations.append(
                FsmViolation("INVALID_STATE", idx, f"Unknown A2A task state '{next_state}'")
            )
            return

        if self.state is None:
            if next_state not in INITIAL_STATES:
                self.violations.append(
                    FsmViolation(
                        "INVALID_INITIAL_STATE",
                        idx,
                        f"Task cannot start in state '{next_state}'; expected one of {sorted(INITIAL_STATES)}",
                    )
                )
            self.state = next_state
        else:
            allowed = VALID_TRANSITIONS.get(self.state, set())
            if next_state not in allowed:
                self.violations.append(
                    FsmViolation(
                        "ILLEGAL_STATE_TRANSITION",
                        idx,
                        f"Illegal transition '{self.state}' -> '{next_state}'",
                    )
                )
            else:
                self.state = next_state

        is_final = event.get("final")
        if is_final is True and self.state not in TERMINAL_STATES:
            self.violations.append(
                FsmViolation(
                    "FINAL_FLAG_ON_NON_TERMINAL",
                    idx,
                    f"final=true cannot be emitted on non-terminal state '{self.state}'",
                )
            )
        if is_final is False and self.state in TERMINAL_STATES:
            self.violations.append(
                FsmViolation(
                    "TERMINAL_WITHOUT_FINAL_FLAG",
                    idx,
                    f"Terminal state '{self.state}' cannot specify final=false",
                )
            )

    def _handle_artifact_update(self, idx: int, event: Dict[str, Any]) -> None:
        if self.state is None:
            self.violations.append(
                FsmViolation("ARTIFACT_BEFORE_START", idx, "Artifact update received before initial task state")
            )
        elif self.state == "input-required":
            self.violations.append(
                FsmViolation("ARTIFACT_DURING_INPUT_REQUIRED", idx, "Artifact emitted while waiting for user input")
            )

        artifact_id = event.get("artifactId")
        if not isinstance(artifact_id, str) or not artifact_id.strip():
            self.violations.append(FsmViolation("MISSING_ARTIFACT_ID", idx, "artifact-update requires artifactId"))
            return

        parts = event.get("parts")
        if not isinstance(parts, list) or not parts:
            self.violations.append(FsmViolation("ARTIFACT_PARTS_EMPTY", idx, "artifact-update requires non-empty parts"))
            return

        append = bool(event.get("append", False))
        last_chunk = bool(event.get("lastChunk", False))
        art = self.artifacts.get(artifact_id)

        if art is None:
            if append:
                self.violations.append(
                    FsmViolation(
                        "APPEND_WITHOUT_INITIAL_CHUNK",
                        idx,
                        f"Artifact '{artifact_id}' received append=true before initial chunk",
                    )
                )
                return
            art = ArtifactState(artifact_id=artifact_id)
            self.artifacts[artifact_id] = art
        else:
            if art.sealed:
                self.violations.append(
                    FsmViolation(
                        "ARTIFACT_ALREADY_SEALED",
                        idx,
                        f"Artifact '{artifact_id}' already emitted lastChunk=true",
                    )
                )
                return
            if not append:
                self.violations.append(
                    FsmViolation(
                        "DUPLICATE_NON_APPEND_ARTIFACT",
                        idx,
                        f"Subsequent chunk for '{artifact_id}' must set append=true",
                    )
                )
                return

        art.chunks_received += 1
        art.parts.extend(parts)
        if last_chunk:
            art.sealed = True

    def report(self) -> TaskFsmReport:
        unsealed = [aid for aid, st in self.artifacts.items() if not st.sealed]
        violations = list(self.violations)
        if self.state in TERMINAL_STATES and unsealed:
            violations.append(
                FsmViolation(
                    "UNSEALED_ARTIFACTS_AT_TERMINATION",
                    max(0, self.events_processed - 1),
                    f"Artifacts missing lastChunk=true before terminal state: {sorted(unsealed)}",
                )
            )
        return TaskFsmReport(
            valid=len(violations) == 0,
            task_id=self.task_id,
            final_state=self.state,
            is_terminal=self.state in TERMINAL_STATES,
            events_processed=self.events_processed,
            assembled_artifacts={aid: list(st.parts) for aid, st in self.artifacts.items()},
            violations=violations,
        )


def verify_task_event_stream(
    events: List[Dict[str, Any]],
    *,
    expected_task_id: Optional[str] = None,
) -> TaskFsmReport:
    """Verify an entire A2A task event list and return a TaskFsmReport."""
    if not isinstance(events, list) or not events:
        raise A2AFsmError("events must be a non-empty list")
    verifier = A2ATaskVerifier(expected_task_id=expected_task_id)
    for event in events:
        verifier.apply(event)
    return verifier.report()
