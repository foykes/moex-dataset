"""Write a new offline dividend release without changing the existing producer outputs."""

import argparse
import hashlib
import json
import os
import tempfile
from datetime import UTC, datetime
from pathlib import Path

from .review import reconcile
from .reviewed import _day, reviewed_export
from .coverage import covered_export
from .sources import read_contributions


def _encode(data):
    return json.dumps(
        data, sort_keys=True, allow_nan=False, separators=(",", ":")
    ).encode()


def publish(source, target, *, source_hashes, requested_tickers, as_of, review=None):
    """Seal the source, reviewed or covered result and preserve its actual capability."""
    if target.exists() or target.is_symlink() or target.parent.is_symlink():
        raise ValueError("Require a fresh export path")
    requested = sorted(set(requested_tickers))
    if not requested or any(
        not ticker or ticker != ticker.strip().upper() for ticker in requested
    ):
        raise ValueError("Invalid request list")
    if set(source_hashes) != {"moex", "dohod"}:
        raise ValueError("Both input digests are required")
    if not isinstance(source, Path) or source.is_symlink() or not source.is_dir():
        raise ValueError("A local source directory is required")
    rows = []
    for family in ("moex", "dohod"):
        rows.extend(
            read_contributions(
                source / (family + ".csv"),
                family=family,
                expected_sha256=source_hashes[family],
            )
        )
    if review is None:
        report = reconcile(rows, as_of=as_of, requested_tickers=requested)
    elif "coverage" in review:
        report = covered_export(rows, as_of=as_of, **review)
        if {rec["scope"]["ticker"] for rec in report["coverage"]} != set(requested):
            raise ValueError("Requested tickers differ from covered periods")
    else:
        report = reviewed_export(
            rows, as_of=as_of, requested_tickers=requested, **review
        )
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
    print(
        publish(
            args.source,
            args.output,
            as_of=args.as_of,
            source_hashes=hashes,
            requested_tickers=args.tickers,
        )
    )


if __name__ == "__main__":
    main()
