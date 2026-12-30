"""A2A task lifecycle state machine and artifact chunk streaming verifier."""
from .core import (
    A2AFsmError,
    A2ATaskVerifier,
    ArtifactState,
    FsmViolation,
    TERMINAL_STATES,
    TaskFsmReport,
    VALID_STATES,
    VALID_TRANSITIONS,
    verify_task_event_stream,
)

__version__ = "0.1.0"
__all__ = [
    "A2AFsmError",
    "A2ATaskVerifier",
    "ArtifactState",
    "FsmViolation",
    "TERMINAL_STATES",
    "TaskFsmReport",
    "VALID_STATES",
    "VALID_TRANSITIONS",
    "verify_task_event_stream",
]
