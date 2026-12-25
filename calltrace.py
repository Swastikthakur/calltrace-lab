"""Replay synthetic voice workflows without contacting any external service."""
from __future__ import annotations

import argparse
from dataclasses import dataclass
import itertools
import json
import random
import sqlite3
import sys
from pathlib import Path


KINDS = {"call_started", "callback_requested", "callback_confirmed", "call_ended"}


@dataclass(frozen=True)
class Event:
    event_id: str
    call_id: str
    sequence: int
    kind: str

    @classmethod
    def parse(cls, obj: object) -> Event:
        if not isinstance(obj, dict) or obj.keys() != {"event_id", "call_id", "sequence", "kind"}:
            raise ValueError("expected exactly event_id, call_id, sequence and kind")
        for key in ("event_id", "call_id"):
            s = obj[key]
            if not isinstance(s, str) or not s.strip() or len(s) > 128:
                raise ValueError(f"invalid {key}")
            try:
                s.encode("utf-8")
            except UnicodeEncodeError as exc:
                raise ValueError(f"invalid {key}: expected valid Unicode") from exc
        if type(obj["sequence"]) is not int or not 0 <= obj["sequence"] < 2**63:
            raise ValueError("sequence must be a non-negative signed 64-bit integer")
        if not isinstance(obj["kind"], str) or obj["kind"] not in KINDS:
            raise ValueError("unknown kind")
        return cls(**obj)


def connect(path: str = ":memory:") -> sqlite3.Connection:
    db = sqlite3.connect(path)
    db.executescript("""
        CREATE TABLE IF NOT EXISTS event (
            event_id TEXT PRIMARY KEY, call_id TEXT NOT NULL,
            sequence INTEGER NOT NULL, kind TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS call_order ON event(call_id, sequence, event_id);
    """)
    return db


def ingest(db: sqlite3.Connection, events: list[Event]) -> int:
    accepted = 0
    with db:
        for event in events:
            row = (event.event_id, event.call_id, event.sequence, event.kind)
            accepted += db.execute("INSERT OR IGNORE INTO event VALUES (?, ?, ?, ?)", row).rowcount
            stored = db.execute("SELECT * FROM event WHERE event_id=?", (event.event_id,)).fetchone()
            if stored != row:
                raise ValueError(f"event ID collision: {event.event_id!r}; batch rolled back")
    return accepted


def replay(db: sqlite3.Connection) -> dict:
    records = db.execute("SELECT call_id, sequence, event_id, kind FROM event ORDER BY call_id, sequence, event_id")
    calls, effects, problems = {}, [], []
    for call_id, chronology in itertools.groupby(records, key=lambda row: row[0]):
        state = "waiting"
        reasons = []
        callback_confirmed = False
        for seq, same_seq in itertools.groupby(chronology, key=lambda row: row[1]):
            group = list(same_seq)
            if len(group) != 1:
                reasons.append(f"ambiguous_sequence:{seq}")
                continue
            kind = group[0][3]
            pair = (state, kind)
            if pair == ("waiting", "call_started"):
                state = "active"
            elif pair == ("active", "callback_requested"):
                state = "requested"
            elif pair == ("requested", "callback_confirmed"):
                callback_confirmed = True
                state = "confirmed"
            elif kind == "call_ended" and state in {"active", "requested", "confirmed"}:
                state = "ended"
            else:
                reasons.append(f"invalid_transition:{state}:{kind}:{seq}")
        if reasons:
            problems.append({"call_id": call_id, "reasons": reasons})
        elif callback_confirmed:
            effects.append({"action": "schedule_callback", "call_id": call_id, "idempotency_key": f"callback:{call_id}"})
        calls[call_id] = state
    return {"calls": calls, "proposed_actions": effects, "quarantined": problems}


def evaluate(events: list[Event], trials: int, seed: int) -> dict:
    def run(batch: list[Event]) -> dict:
        with connect() as db:
            ingest(db, batch)
            out = replay(db)
        db.close()
        return out

    reference = run(events)
    mixed_runs, dropped_runs = 0, 0
    rng = random.Random(seed)
    for _ in range(trials):
        mixed = events + [rng.choice(events)]
        rng.shuffle(mixed)
        mixed_runs += run(mixed) == reference
        omitted = rng.randrange(len(mixed))
        missing = mixed[omitted].event_id
        cut = [item for item in mixed if item.event_id != missing]
        # Missing events can invalidate a call; loss must never invent a callback.
        expected = {effect["call_id"] for effect in reference["proposed_actions"]}
        actual = {effect["call_id"] for effect in run(cut)["proposed_actions"]}
        dropped_runs += actual <= expected
    return {
        "seed": seed,
        "trials": trials,
        "duplicate_and_reorder_converged": mixed_runs,
        "missing_event_did_not_invent_actions": dropped_runs,
        "reference": reference,
    }


def _unique_json_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    """Reject duplicate JSON fields rather than silently keeping the last value."""
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError(f"duplicate JSON field: {key!r}")
        obj[key] = value
    return obj


def read_events(path: Path) -> list[Event]:
    out = []
    # Split only on JSONL record newlines; Unicode line separators are valid inside strings.
    for number, line in enumerate(path.read_text(encoding="utf-8").split("\n"), 1):
        if line.strip():
            try:
                out.append(Event.parse(json.loads(line, object_pairs_hook=_unique_json_object)))
            except ValueError as exc:
                raise ValueError(f"{path.name}:{number}: {exc}") from exc
    if not out:
        raise ValueError("expected at least one event")
    return out


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    subs = p.add_subparsers(dest="command", required=True)
    common = subs.add_parser("replay", help="ingest and replay JSONL")
    common.add_argument("input", type=Path)
    common.add_argument("--db", default=":memory:")
    fault = subs.add_parser("evaluate", help="compare seeded delivery-fault runs")
    fault.add_argument("input", type=Path)
    fault.add_argument("--trials", type=int, default=100)
    fault.add_argument("--seed", type=int, default=7)
    args = p.parse_args()
    try:
        data = read_events(args.input)
        if args.command == "replay":
            db = connect(args.db)
            try:
                saved = ingest(db, data)
                result = {"accepted": saved, "duplicates": len(data)-saved, **replay(db)}
            finally:
                db.close()
        else:
            if not 1 <= args.trials <= 10000:
                raise ValueError("--trials must be between 1 and 10000")
            result = evaluate(data, args.trials, args.seed)
        print(json.dumps(result, indent=2, sort_keys=True))
        if args.command == "evaluate" and any(
            result[key] != args.trials
            for key in ("duplicate_and_reorder_converged", "missing_event_did_not_invent_actions")
        ):
            return 1
        return 0
    except (ValueError, OSError, sqlite3.Error) as exc:
        print(f"calltrace: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
