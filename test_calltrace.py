import itertools
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

from calltrace import Event, connect, evaluate, ingest, read_events, replay


GOOD = [
    Event("1", "demo", 1, "call_started"),
    Event("2", "demo", 2, "callback_requested"),
    Event("3", "demo", 3, "callback_confirmed"),
    Event("4", "demo", 4, "call_ended"),
]


class ReplayTests(unittest.TestCase):
    def setUp(self):
        self.db = connect()
        self.addCleanup(self.db.close)

    def test_all_permutations_converge(self):
        for batch in itertools.permutations(GOOD):
            with self.subTest(batch=batch):
                self.db.execute("DELETE FROM event")
                ingest(self.db, [*batch, GOOD[1]])
                self.assertEqual(replay(self.db)["proposed_actions"], [
                    {"action": "schedule_callback", "call_id": "demo", "idempotency_key": "callback:demo"}
                ])

    def test_duplicate_counts_are_idempotent(self):
        self.assertEqual(ingest(self.db, GOOD + GOOD), len(GOOD))
        self.assertEqual(ingest(self.db, GOOD), 0)

    def test_conflicting_identity_rolls_back_entire_batch(self):
        ingest(self.db, GOOD[:1])
        with self.assertRaisesRegex(ValueError, "collision"):
            ingest(self.db, [GOOD[1], Event("1", "other", 1, "call_started")])
        self.assertEqual(self.db.execute("SELECT event_id FROM event").fetchall(), [("1",)])

    def test_conflicting_sequence_quarantines_actions(self):
        ingest(self.db, [*GOOD, Event("collision", "demo", 3, "call_ended")])
        out = replay(self.db)
        self.assertIn("ambiguous_sequence:3", out["quarantined"][0]["reasons"])
        self.assertEqual(out["proposed_actions"], [])

    def test_orphan_confirmation_has_no_effect(self):
        ingest(self.db, [GOOD[0], GOOD[2], GOOD[3]])
        self.assertEqual(replay(self.db)["proposed_actions"], [])
        self.assertEqual(replay(self.db)["quarantined"][0]["call_id"], "demo")

    def test_late_request_repairs_incomplete_replay(self):
        ingest(self.db, [GOOD[0], GOOD[2], GOOD[3]])
        self.assertEqual(len(replay(self.db)["quarantined"]), 1)
        ingest(self.db, [GOOD[1]])
        self.assertEqual(len(replay(self.db)["proposed_actions"]), 1)

    def test_validation_rejects_bool_and_extra_private_payload(self):
        base = dict(event_id="X", call_id="demo", sequence=1, kind="call_started")
        for invalid in (dict(base, sequence=True), dict(base, recording_url="x"), dict(base, kind=[])):
            with self.assertRaises(ValueError):
                Event.parse(invalid)

    def test_seeded_evaluation_is_repeatable(self):
        sample = read_events(Path("sample.jsonl"))
        a, b = (evaluate(sample, trials=40, seed=35) for _ in range(2))
        self.assertEqual(a, b)
        self.assertEqual(a["duplicate_and_reorder_converged"], 40)
        self.assertEqual(a["missing_event_did_not_invent_actions"], 40)

    def test_cli_redelivery_persists(self):
        with tempfile.TemporaryDirectory() as directory:
            cmd = [sys.executable, "calltrace.py", "replay", "sample.jsonl", "--db", str(Path(directory) / "calls.db")]
            first = json.loads(subprocess.check_output(cmd, text=True))
            second = json.loads(subprocess.check_output(cmd, text=True))
            self.assertEqual(first["accepted"], 9)
            self.assertEqual(second["accepted"], 0)
            self.assertEqual(first["proposed_actions"], second["proposed_actions"])

    def test_cli_rejects_duplicate_json_fields_before_ingesting(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "duplicate.jsonl"
            database = Path(directory) / "calls.db"
            valid = '{"event_id":"a","call_id":"demo","sequence":1,"kind":"call_started"}'
            ambiguous = '{"event_id":"b","call_id":"demo","sequence":2,"sequence":3,"kind":"callback_requested"}'
            path.write_text(valid + "\n" + ambiguous + "\n", encoding="utf-8")
            output = subprocess.run(
                [sys.executable, "calltrace.py", "replay", str(path), "--db", str(database)],
                capture_output=True, text=True,
            )
            self.assertEqual(output.returncode, 2)
            self.assertIn("duplicate.jsonl:2: duplicate JSON field: 'sequence'", output.stderr)
            self.assertFalse(database.exists())

    def test_cli_preserves_unicode_line_separators_in_json_strings(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "unicode.jsonl"
            records = [
                dict(event_id="start", call_id="call\u2028\u2029\u0085a", sequence=1, kind="call_started"),
                dict(event_id="request", call_id="call\u2028\u2029\u0085a", sequence=2, kind="callback_requested"),
                dict(event_id="confirm", call_id="call\u2028\u2029\u0085a", sequence=3, kind="callback_confirmed"),
            ]
            path.write_text(
                "\r\n".join(json.dumps(record, ensure_ascii=False) for record in records) + "\r\n",
                encoding="utf-8",
            )
            output = subprocess.run(
                [sys.executable, "calltrace.py", "replay", str(path)],
                capture_output=True, text=True,
            )
            self.assertEqual(output.returncode, 0, output.stderr)
            self.assertEqual(json.loads(output.stdout)["proposed_actions"], [
                {"action": "schedule_callback", "call_id": "call\u2028\u2029\u0085a",
                 "idempotency_key": "callback:call\u2028\u2029\u0085a"}
            ])

    def test_cli_rejects_unpaired_surrogates_before_creating_database(self):
        base = dict(event_id="start", call_id="demo", sequence=1, kind="call_started")
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "invalid.jsonl"
            database = Path(directory) / "calls.db"
            for key in ("event_id", "call_id"):
                for surrogate in ("\ud800", "\udfff"):
                    with self.subTest(key=key, surrogate=repr(surrogate)):
                        invalid = dict(base, sequence=2, event_id="request", kind="callback_requested")
                        invalid[key] = surrogate
                        path.write_text(json.dumps(base) + "\n" + json.dumps(invalid) + "\n",
                                        encoding="utf-8")
                        output = subprocess.run(
                            [sys.executable, "calltrace.py", "replay", str(path), "--db", str(database)],
                            capture_output=True, text=True,
                        )
                        self.assertEqual(output.returncode, 2)
                        self.assertIn(f"invalid.jsonl:2: invalid {key}: expected valid Unicode", output.stderr)
                        self.assertFalse(database.exists())

    def test_cli_accepts_escaped_non_bmp_unicode_identifiers(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "valid.jsonl"
            event = dict(event_id="start-😀", call_id="demo-😀", sequence=1, kind="call_started")
            path.write_text(json.dumps(event) + "\n", encoding="utf-8")
            output = subprocess.run(
                [sys.executable, "calltrace.py", "replay", str(path)],
                capture_output=True, text=True,
            )
            self.assertEqual(output.returncode, 0, output.stderr)
            self.assertEqual(json.loads(output.stdout)["calls"], {"demo-😀": "active"})

    def test_cli_validation_failure_has_useful_exit_status(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "broken.jsonl"
            path.write_text('{"event_id":"1"}\n', encoding="utf-8")
            output = subprocess.run([sys.executable, "calltrace.py", "replay", str(path)], capture_output=True, text=True)
            self.assertEqual(output.returncode, 2)
            self.assertIn("broken.jsonl:1", output.stderr)


if __name__ == "__main__":
    unittest.main()
