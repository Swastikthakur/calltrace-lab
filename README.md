# CallTrace Lab

Replay a voice workflow before it touches a CRM or schedules a callback. CallTrace Lab ingests synthetic JSONL call events, rebuilds state in source-sequence order, and shows which actions a downstream system could safely propose. It makes no calls, sends no messages, and writes nothing to a CRM.

## Demo

Requires Python 3.11+ and no third-party packages.

```sh
python calltrace.py replay sample.jsonl
python calltrace.py evaluate sample.jsonl --trials 500 --seed 7
python -m unittest -v
```

The sample has ten deliveries: nine distinct events and one duplicate. It proposes one callback for `demo-a`, quarantines `demo-b` because the confirmation has no matching request, and leaves `demo-c` alone. To check persistence, run `python calltrace.py replay sample.jsonl --db demo.sqlite` twice. The second run accepts zero new events and recomputes the same proposed action.

## Architecture

```mermaid
flowchart LR
  A[Synthetic JSONL] --> B[Strict schema validation]
  B --> C[(SQLite event ledger)]
  C --> D[Order each call by source sequence]
  D --> E[Replay state transitions]
  E --> F[Proposed callbacks and idempotency keys]
  E --> G[Quarantined calls and reasons]
  H[Seeded fault evaluator] --> B
  F --> H
  G --> H
```

| Layer | Contract |
| --- | --- |
| Ingestion | A repeated ID with identical fields has no effect. Reusing an ID for different content rolls back the entire incoming batch. |
| Ordering | Source sequence, not webhook arrival order, drives replay. Different events at the same sequence make that call ambiguous. |
| State | A callback proposal needs a started call, a request, then a confirmation. Invalid transitions suppress all proposals for that call until replay is clean. |
| Effects | Output is a proposal, not a side effect. A separate production adapter would need a durable outbox and a unique constraint on each idempotency key. |

Example event:

```json
{"event_id":"a2","call_id":"demo-a","sequence":2,"kind":"callback_requested"}
```

Use stable identifiers from an authorized synthetic fixture and the sequence assigned by the source. The loader rejects unknown fields to avoid accidentally bringing transcripts, phone numbers, or recording URLs into the lab. The input is small-fixture JSONL loaded into memory, not a streaming production service.

## Evaluation

On the included fixture, all 500 seeded duplicate/reorder runs reproduced the baseline, and none of the 500 single-event-loss runs introduced a callback absent from that baseline. This checks the fixture and seed, not a universal guarantee or a performance benchmark. Use the command with your own synthetic traces to test other cases. The evaluator exits nonzero when a run diverges. Replay cannot infer unseen events or prove that a provider has finished delivery.

CI runs the unit tests and evaluation on Python 3.11–3.13. To use the optional container:

```sh
docker build -t calltrace-lab .
docker run --rm calltrace-lab
```

## Design references and original work

- [Temporal Event History](https://docs.temporal.io/encyclopedia/event-history) illustrates reconstructing state from durable events.
- [Stripe webhook delivery](https://docs.stripe.com/webhooks#event-ordering) documents out-of-order delivery; its webhook guide also covers duplicate delivery.

No upstream source is included. The implementation here combines a transactional ledger, a voice-specific policy reducer, per-call quarantine, and reproducible fault evaluation on a synthetic fixture. It is independent of any employer’s workflows, customer data, credentials, or infrastructure.

Next: add provider-neutral fixture import, compare two reducer versions on the same history, and prototype finality markers for production delivery contracts.

MIT licensed.
