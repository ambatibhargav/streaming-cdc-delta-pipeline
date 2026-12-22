"""Command-line entry point for the local (no-Spark) demo.

Examples
--------
    python -m streaming_cdc.cli generate --out data/sample_events.jsonl
    python -m streaming_cdc.cli run --input data/sample_events.jsonl
    python -m streaming_cdc.cli run --input data/sample_events.jsonl \
        --batch-size 8 --checkpoint /tmp/cdc-checkpoint.json

``run`` simulates micro-batches, prints a JSON report per batch plus the
final silver table, gold aggregates and reconciliation result.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from streaming_cdc.events import ChangeEvent
from streaming_cdc.generator import generate_events
from streaming_cdc.local_pipeline import LocalCdcPipeline


def _cmd_generate(args: argparse.Namespace) -> int:
    events = generate_events(n_customers=args.customers, seed=args.seed)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(
        "".join(event.to_json() + "\n" for event in events), encoding="utf-8"
    )
    print(f"Wrote {len(events)} synthetic events to {out}")
    return 0


def _cmd_run(args: argparse.Namespace) -> int:
    events = [
        ChangeEvent.from_dict(json.loads(line))
        for line in Path(args.input).read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    pipeline = LocalCdcPipeline()
    if args.restore and Path(args.restore).exists():
        pipeline = LocalCdcPipeline.restore_checkpoint(args.restore)
        print(f"Restored checkpoint from {args.restore} "
              f"(batch {pipeline.batch_id})", file=sys.stderr)

    # Chunk the file into micro-batches, like a streaming trigger would.
    for start in range(0, len(events), args.batch_size):
        report = pipeline.process_batch(events[start:start + args.batch_size])
        print(json.dumps(report.summary(), sort_keys=True))

    if args.checkpoint:
        pipeline.save_checkpoint(args.checkpoint)
        print(f"Checkpoint saved to {args.checkpoint}", file=sys.stderr)

    print("\nSilver (current state, incl. tombstones):")
    for entity_id in sorted(pipeline.silver):
        print(json.dumps(pipeline.silver[entity_id].to_dict(), sort_keys=True))
    print("\nGold: active customers by city")
    print(json.dumps(pipeline.gold_active_by("city"), sort_keys=True))
    print("\nReconciliation:")
    print(json.dumps(pipeline.reconciliation().summary(), sort_keys=True))
    return 0 if pipeline.reconciliation().reconciled else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="streaming-cdc", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    gen = sub.add_parser("generate", help="Generate synthetic CDC events (JSONL)")
    gen.add_argument("--out", default="data/sample_events.jsonl")
    gen.add_argument("--customers", type=int, default=12)
    gen.add_argument("--seed", type=int, default=42)
    gen.set_defaults(func=_cmd_generate)

    run = sub.add_parser("run", help="Run the local micro-batch simulator")
    run.add_argument("--input", default="data/sample_events.jsonl")
    run.add_argument("--batch-size", type=int, default=8)
    run.add_argument("--checkpoint", help="Save checkpoint JSON to this path")
    run.add_argument("--restore", help="Restore checkpoint JSON before running")
    run.set_defaults(func=_cmd_run)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
