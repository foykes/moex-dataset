"""Build a source-only audit with a lossless evidence trail and no inferred cash flows."""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Iterable
from datetime import date
from decimal import Decimal
from typing import Any

from .sources import Contribution


def reconcile(
    contributions: Iterable[Contribution],
    *,
    as_of: date,
    requested_tickers: Iterable[str],
) -> dict[str, Any]:
    """Use ticker/date to flag review candidates, never to resolve ownership or timing."""
    rows = tuple(contributions)
    keys = [row.evidence_id for row in rows]
    if len(set(keys)) != len(keys):
        raise ValueError("Repeated evidence identity.")
    groups: dict[tuple[str, date], list[Contribution]] = defaultdict(list)
    for row in rows:
        day = row.registry_close_date or row.unverified_dt
        if day is not None and not row.is_forecast:
            groups[row.ticker, day].append(row)

    evidence = []
    counts: Counter[str] = Counter()
    seen: set[str] = set()
    for row in rows:
        flags = {"missing_verified_payment", "unverified_identity"}
        day = row.registry_close_date or row.unverified_dt
        if row.is_forecast:
            flags.add("forecast")
        if row.event_status in ("cancelled", "canceled", "отменен", "отменён"):
            flags.add("cancelled")
        if row.family == "moex":
            flags.add("unverified_dt_semantics")
        if not row.currency:
            flags.add("missing_currency")
        if not row.announcement_date:
            flags.add("missing_announcement")
        elif row.announcement_date > as_of:
            flags.add("future_announcement")
        elif (
            row.registry_close_date and row.announcement_date > row.registry_close_date
        ):
            flags.add("late_announcement")
        if day is None:
            flags.add("missing_source_date")
        elif day > as_of:
            flags.add("future_source_date")
        if day is not None and not row.is_forecast:
            group = groups[row.ticker, day]
            if any(other.family != row.family for other in group):
                flags.add("cross_source_candidate")
            same = [
                other
                for other in group
                if other.family == row.family
                and other.currency == row.currency
                and other.isin == row.isin
            ]
            if any(
                other.dividend_per_share != row.dividend_per_share for other in same
            ):
                flags.add("conflicting_nominal")
            if sum(_fingerprint(x) == _fingerprint(row) for x in same) > 1:
                flags.add("duplicate_candidate")
            # Cross-source amounts are diagnostic only. Never assume a currency.
            for other in group:
                if other.family == row.family:
                    continue
                if (
                    not row.currency
                    or not other.currency
                    or row.currency != other.currency
                ):
                    flags.add("incomparable_currency")
                elif abs(row.dividend_per_share - other.dividend_per_share) > Decimal(
                    "1e-12"
                ):
                    flags.add("conflicting_nominal")
        counts.update(flags)
        seen.add(row.ticker)
        evidence.append(
            {
                "evidence_id": row.evidence_id,
                "source_family": row.family,
                "source_reference": row.source_reference,
                "original": dict(row.original),
                "source_event_id": row.source_event_id,
                "revision_id": row.revision_id,
                "instrument_id": row.instrument_id,
                "isin": row.isin,
                "ticker": row.ticker,
                "announcement_date": _iso(row.announcement_date),
                "registry_close_date": _iso(row.registry_close_date),
                "unverified_dt": _iso(row.unverified_dt),
                "ex_date": None,
                "eligibility_date": None,
                "payment_date": None,
                "dividend_per_share": str(row.dividend_per_share),
                "currency": row.currency,
                "event_status": row.event_status,
                "is_forecast": row.is_forecast,
                "review_flags": sorted(flags),
            }
        )
    return {
        "schema_version": "dividend_contributions_v1",
        "as_of": as_of.isoformat(),
        "capability": "source_only",
        "coverage_complete": False,
        "missing_source_tickers": sorted(set(requested_tickers) - seen),
        "certified_zero_events": [],
        "counts": dict(sorted(counts.items())),
        "evidence": evidence,
        "realized": [],
    }


def _fingerprint(row: Contribution) -> tuple[object, ...]:
    return (
        row.source_event_id,
        row.revision_id,
        row.event_status,
        row.instrument_id,
        row.announcement_date,
        row.dividend_per_share,
        row.source_reference if row.family == "dohod" else row.isin,
    )


def _iso(value: date | None) -> str | None:
    return value.isoformat() if value else None
