"""Generate a deterministic, incrementally consumable TPC-DS raw batch."""

import argparse
import json
import re
import shutil
import time
from pathlib import Path

import duckdb

DIMENSIONS = ("date_dim", "item", "customer", "customer_address", "store")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--scale", type=float, default=1)
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--batch-count", type=int, default=4)
    parser.add_argument("--batch-index", type=int, default=0)
    parser.add_argument("--output", type=Path, default=Path("/data/raw/tpcds"))
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", args.batch_id):
        parser.error("batch-id must contain only letters, digits, _ or -")
    if args.scale <= 0 or args.batch_count <= 0 or not 0 <= args.batch_index < args.batch_count:
        parser.error("scale and batch-count must be positive; batch-index must be in range")

    target = args.output / f"batch_id={args.batch_id}"
    tmp = target.with_name(f".{target.name}.tmp")
    if (target / "_SUCCESS").exists():
        print(json.dumps({"event": "already_generated", "path": str(target)}))
        return
    shutil.rmtree(tmp, ignore_errors=True)
    tmp.mkdir(parents=True)

    started = time.monotonic()
    con = duckdb.connect()
    con.execute("LOAD tpcds")
    con.execute("CALL dsdgen(sf = ?)", [args.scale])
    for table in DIMENSIONS:
        con.execute(f"COPY {table} TO '{tmp / f'{table}.parquet'}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    con.execute(
        f"COPY (SELECT * FROM store_sales WHERE hash(ss_ticket_number, ss_item_sk) % {args.batch_count} = {args.batch_index}) "
        f"TO '{tmp / 'store_sales.parquet'}' (FORMAT PARQUET, COMPRESSION ZSTD)"
    )
    manifest = {
        "batch_id": args.batch_id,
        "batch_index": args.batch_index,
        "batch_count": args.batch_count,
        "scale_factor": args.scale,
        "elapsed_seconds": round(time.monotonic() - started, 3),
    }
    (tmp / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    (tmp / "_SUCCESS").touch()
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists():
        shutil.rmtree(target)
    tmp.replace(target)
    print(json.dumps({"event": "generated", **manifest}))


if __name__ == "__main__":
    main()

