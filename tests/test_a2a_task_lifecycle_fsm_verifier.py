import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from a2a_task_lifecycle_fsm_verifier import (
    A2AFsmError,
    A2ATaskVerifier,
    verify_task_event_stream,
)
from a2a_task_lifecycle_fsm_verifier.cli import main


class TestA2ATaskLifecycleFsmVerifier(unittest.TestCase):
    def test_valid_full_lifecycle_with_chunked_artifact(self):
        events = [
            {"kind": "status-update", "taskId": "t1", "contextId": "c1", "state": "submitted"},
            {"kind": "status-update", "taskId": "t1", "contextId": "c1", "state": "working"},
            {"kind": "status-update", "taskId": "t1", "contextId": "c1", "state": "input-required"},
            {"kind": "status-update", "taskId": "t1", "contextId": "c1", "state": "working"},
            {
                "kind": "artifact-update",
                "taskId": "t1",
                "artifactId": "doc",
                "append": False,
                "lastChunk": False,
                "parts": ["part1-"],
            },
            {
                "kind": "artifact-update",
                "taskId": "t1",
                "artifactId": "doc",
                "append": True,
                "lastChunk": True,
                "parts": ["part2"],
            },
            {"kind": "status-update", "taskId": "t1", "contextId": "c1", "state": "completed", "final": True},
        ]
        rep = verify_task_event_stream(events)
        self.assertTrue(rep.valid)
        self.assertTrue(rep.is_terminal)
        self.assertEqual(rep.final_state, "completed")
        self.assertEqual(rep.assembled_artifacts["doc"], ["part1-", "part2"])

    def test_terminal_state_immutability_enforced(self):
        for term in ("completed", "failed", "canceled", "rejected"):
            rep = verify_task_event_stream(
                [
                    {"kind": "status-update", "taskId": "t1", "state": "submitted"},
                    {"kind": "status-update", "taskId": "t1", "state": term, "final": True},
                    {"kind": "status-update", "taskId": "t1", "state": "working"},
                ]
            )
            self.assertFalse(rep.valid)
            self.assertIn("TERMINAL_STATE_MUTATION", {v.code for v in rep.violations})

    def test_illegal_transitions_and_initial_state(self):
        rep = verify_task_event_stream(
            [
                {"kind": "status-update", "taskId": "t1", "state": "completed", "final": True},
            ]
        )
        self.assertFalse(rep.valid)
        self.assertIn("INVALID_INITIAL_STATE", {v.code for v in rep.violations})

        verifier = A2ATaskVerifier()
        verifier.apply({"kind": "status-update", "taskId": "t1", "state": "submitted"})
        verifier.apply({"kind": "status-update", "taskId": "t1", "state": "input-required"})
        verifier.apply({"kind": "status-update", "taskId": "t1", "state": "rejected"})
        self.assertIn("ILLEGAL_STATE_TRANSITION", {v.code for v in verifier.report().violations})

    def test_artifact_append_and_last_chunk_integrity(self):
        rep = verify_task_event_stream(
            [
                {"kind": "status-update", "taskId": "t1", "state": "working"},
                {"kind": "artifact-update", "taskId": "t1", "artifactId": "a1", "append": True, "lastChunk": False, "parts": ["x"]},
                {"kind": "artifact-update", "taskId": "t1", "artifactId": "a2", "append": False, "lastChunk": True, "parts": ["y"]},
                {"kind": "artifact-update", "taskId": "t1", "artifactId": "a2", "append": True, "lastChunk": True, "parts": ["z"]},
                {"kind": "status-update", "taskId": "t1", "state": "completed", "final": True},
            ]
        )
        codes = {v.code for v in rep.violations}
        self.assertIn("APPEND_WITHOUT_INITIAL_CHUNK", codes)
        self.assertIn("ARTIFACT_ALREADY_SEALED", codes)

    def test_unsealed_artifact_at_termination_and_bad_input(self):
        rep = verify_task_event_stream(
            [
                {"kind": "status-update", "taskId": "t1", "state": "working"},
                {"kind": "artifact-update", "taskId": "t1", "artifactId": "a1", "append": False, "lastChunk": False, "parts": ["x"]},
                {"kind": "status-update", "taskId": "t1", "state": "completed", "final": True},
            ]
        )
        self.assertIn("UNSEALED_ARTIFACTS_AT_TERMINATION", {v.code for v in rep.violations})

        with self.assertRaises(A2AFsmError):
            verify_task_event_stream([])

    def test_cli_demo_and_input_file(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = main(["--demo", "--json"])
        self.assertEqual(rc, 0)
        demo = json.loads(buf.getvalue())
        self.assertTrue(demo["reports"][0]["valid"])
        self.assertFalse(demo["reports"][1]["valid"])

        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "events.json"
            p.write_text(
                json.dumps(
                    {
                        "events": [
                            {"kind": "status-update", "taskId": "t9", "state": "submitted"},
                            {"kind": "status-update", "taskId": "t9", "state": "completed", "final": True},
                        ]
                    }
                ),
                encoding="utf-8",
            )
            out = io.StringIO()
            with redirect_stdout(out):
                rc2 = main(["--input", str(p), "--json"])
            self.assertEqual(rc2, 0)
            self.assertTrue(json.loads(out.getvalue())["valid"])


if __name__ == "__main__":
    unittest.main()
