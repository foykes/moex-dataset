"""Write a new offline dividend release without changing the existing producer outputs."""

import argparse
import hashlib
import json
import os
import tempfile
from datetime import UTC, datetime
from pathlib import Path

from .review import reconcile
from .reviewed import _day
from .sources import read_contributions


def _encode(data):
    return json.dumps(
        data, sort_keys=True, allow_nan=False, separators=(",", ":")
    ).encode()


def publish(report, target, *, source_hashes, requested_tickers):
    """Seal the source, reviewed or covered result and preserve its actual capability."""
    if target.exists() or target.is_symlink() or target.parent.is_symlink():
        raise ValueError("Require a fresh export path")
    requested = sorted(set(requested_tickers))
    if not requested or any(
        not ticker or ticker != ticker.strip().upper() for ticker in requested
    ):
        raise ValueError("Invalid request list")
    seen = {row["ticker"] for row in report["evidence"]}
    if report["missing_source_tickers"] != sorted(set(requested) - seen) or any(
        item["ticker"] not in requested for item in report.get("revisions", [])
    ):
        raise ValueError("Request differs from reconciled universe")
    if set(source_hashes) != {"moex", "dohod"}:
        raise ValueError("Expected both source families")
    for item in report["evidence"]:
        family = item["source_family"]
        if not item["evidence_id"].startswith(f"{family}:{source_hashes[family]}:"):
            raise ValueError("Source identity mismatch")
    if "coverage" in report and {
        row["scope"]["ticker"] for row in report["coverage"]
    } != set(requested):
        raise ValueError("Requested tickers differ from covered periods")
    material = {
        "format": "nominal_dividends_v1",
        "sources": source_hashes,
        "requested_tickers": requested,
        "result": report,
    }
    pin = hashlib.sha256(_encode(material)).hexdigest()
    document = {
        **material,
        "export_id": pin,
        "generated_at": datetime.now(UTC).isoformat(),
    }
    with tempfile.TemporaryDirectory(dir=target.parent) as tmp:
        local = Path(tmp) / "dividends.json"
        local.write_bytes(_encode(document) + b"\n")
        os.link(local, target)
    return pin


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--moex-sha256", required=True)
    parser.add_argument("--dohod-sha256", required=True)
    parser.add_argument("--as-of", required=True, type=_day)
    parser.add_argument("--tickers", required=True, nargs="+")
    args = parser.parse_args()
    hashes = {"moex": args.moex_sha256, "dohod": args.dohod_sha256}
    rows = []
    for family, digest in hashes.items():
        rows.extend(
            read_contributions(
                args.source / (family + ".csv"), family=family, expected_sha256=digest
            )
        )
    report = reconcile(rows, as_of=args.as_of, requested_tickers=args.tickers)
    print(
        publish(
            report, args.output, source_hashes=hashes, requested_tickers=args.tickers
        )
    )


if __name__ == "__main__":
    main()
