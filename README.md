# A2A Task Lifecycle FSM Verifier ⚡

<p align="center">
  <img src="assets/architecture.svg" alt="A2A Task Lifecycle FSM Verifier Architecture" width="100%">
</p>

<p align="center">
  <a href="https://github.com/ejajmahmud/a2a-task-lifecycle-fsm-verifier/releases"><img src="https://img.shields.io/github/v/release/ejajmahmud/a2a-task-lifecycle-fsm-verifier?color=blue&label=version" alt="GitHub release"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-MIT-blue.svg" alt="License: MIT"></a>
  <a href="https://www.python.org/"><img src="https://img.shields.io/badge/python-3.9+-3776AB.svg?style=flat&logo=python&logoColor=white" alt="Python 3.9+"></a>
  <a href="https://github.com/ejajmahmud/a2a-task-lifecycle-fsm-verifier/actions"><img src="https://img.shields.io/badge/tests-passing-brightgreen.svg" alt="Tests"></a>
</p>

**A2A Task Lifecycle FSM Verifier** is a production-ready developer tool and connector: Verifies Agent-to-Agent (A2A) task state machine transitions, artifact chunk append/lastChunk streaming integrity, and terminal-state immutability.

---

## 🚀 Problem Statement

Multi-agent A2A task streams that allow transitions out of terminal states (completed, failed, canceled, rejected), skip required lifecycle edges, or append chunks after lastChunk=true corrupt downstream task state and agent orchestration logs.

---

## ⚡ Architecture Flow

```mermaid
flowchart LR
    Ev["A2A Task Event Stream"] --> FSM["7-State Transition Guard"]
    FSM --> Term["Terminal Immutability Lock"]
    Ev --> Art["Artifact append/lastChunk Verifier"]
    Term --> Rep["TaskFsmReport"]
    Art --> Rep
```

---

## 📊 Performance Benchmarks

| Metric | Ad-hoc Status String | Unordered Event Log | A2A FSM Verifier | Improvement |
|---|---|---|---|---|
| Terminal Mutation Guard | None | Post-mortem manual grep | Real-time lock on 4 terminal states | **100% terminal immutability** |
| Chunk Stream Integrity | Overwrites parts | Lost tail chunks | Strict `append` & `lastChunk` seal | **Zero corrupted artifacts** |
| Edge Conformance | Allows any transition | Undetected jumps | Deterministic 7-state A2A FSM matrix | **Full protocol compliance** |

---

## 🛠️ Installation & Quickstart

```bash
pip install a2a_task_lifecycle_fsm_verifier
```

### Python API

```python
from a2a_task_lifecycle_fsm_verifier import verify_task_event_stream

events = [
    {"kind": "status-update", "taskId": "task-1", "state": "submitted"},
    {"kind": "status-update", "taskId": "task-1", "state": "working"},
    {"kind": "artifact-update", "taskId": "task-1", "artifactId": "art-1", "append": False, "lastChunk": False, "parts": ["Hello "]},
    {"kind": "artifact-update", "taskId": "task-1", "artifactId": "art-1", "append": True, "lastChunk": True, "parts": ["World"]},
    {"kind": "status-update", "taskId": "task-1", "state": "completed", "final": True},
]
report = verify_task_event_stream(events)
print(report.valid, report.final_state, report.assembled_artifacts)
```

### CLI Usage

```bash
a2a-task-lifecycle-fsm-verifier --help
```

---

## 📄 License

MIT License © 2026 Ejaj Mahmud
