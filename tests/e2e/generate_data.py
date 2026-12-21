"""Generate deterministic application events for the outbox e2e tests."""

import argparse
import json
from pathlib import Path


DEFAULT_AGGREGATES_PER_TYPE = 3
DEFAULT_OUTPUT = Path(__file__).with_name("test-data.json")

LIFECYCLES = {
    "customer": (
        ("registered", {"name": "Анна", "plan": "free"}),
        ("plan_changed", {"plan": "pro"}),
        ("deactivated", {"reason": "requested_by_customer"}),
    ),
    "order": (
        ("placed", {"total_minor": 129900, "currency": "RUB"}),
        ("paid", {"payment_method": "card"}),
        ("shipped", {"carrier": "pickup"}),
    ),
    "invoice": (
        ("issued", {"total_minor": 129900, "currency": "RUB"}),
        ("sent", {"channel": "email"}),
        ("settled", {"balance_minor": 0}),
    ),
    "document": (
        ("created", {"title": "Договор", "status": "draft"}),
        ("edited", {"title": "Договор поставки"}),
        ("published", {"status": "published"}),
    ),
}


def generate_events(aggregates_per_type):
    """Emit interleaved aggregates while keeping each aggregate's sequence ordered."""
    # Emit one lifecycle step across all aggregates before moving to the next step.
    for seq in range(1, max(map(len, LIFECYCLES.values())) + 1):
        for number in range(1, aggregates_per_type + 1):
            for aggregate_type, lifecycle in LIFECYCLES.items():
                if seq > len(lifecycle):
                    continue

                yield generate_item(number, aggregate_type, seq)

def generate_item(id_: int, aggregate_type: str, seq: int) -> dict:
    # Translate the sequence number into the corresponding lifecycle action.
    action, fields = LIFECYCLES[aggregate_type][seq - 1]
    aggregate_id = f"{aggregate_type}-{id_:03d}"
    # Encode payload and headers as strings to match the public Go event type.
    return {
        "AggregateType": aggregate_type,
        "AggregateID": aggregate_id,
        "EventType": f"{aggregate_type}.{action}",
        "Payload": json.dumps({"id": aggregate_id, **fields}, ensure_ascii=False),
        "Headers": json.dumps({
            "source": "storefront",
            "trace_id": f"{aggregate_id}-{seq}",
        }),
        "DedupKey": f"{aggregate_id}:{seq}",
        "Seq": seq,
    }

def main():
    # Parse fixture size and output path before building the event list.
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--aggregates-per-type", type=int, default=DEFAULT_AGGREGATES_PER_TYPE)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args()
    if args.aggregates_per_type < 1:
        parser.error("--aggregates-per-type must be at least 1")

    # Write a stable JSON array for go:embed to include in the test binary.
    events = list(generate_events(args.aggregates_per_type))
    args.output.write_text(json.dumps(events, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"Wrote {len(events)} events to {args.output}")


if __name__ == "__main__":
    main()
