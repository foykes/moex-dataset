"""External proof of the complete set of nominal events for specific listing intervals."""

import hashlib
import json

from .reviewed import _day, _verify_documents, reviewed_export


SCOPE_FIELDS = {"instrument_id", "board", "ticker", "isin", "first", "last"}
PROOF_FIELDS = {"historical_listing", "period_inventory", "revision_history"}


def _scope(scope, as_of):
    if (
        not isinstance(scope, dict)
        or set(scope) != SCOPE_FIELDS
        or any(
            not isinstance(value, str)
            or not value.strip()
            or value != value.strip()
            or "::" in value
            for value in scope.values()
        )
    ):
        raise ValueError("Invalid requested listing")
    if (
        scope["ticker"] != scope["ticker"].upper()
        or scope["board"] != scope["board"].upper()
    ):
        raise ValueError("Noncanonical listing identity")
    if not _day(scope["first"]) <= _day(scope["last"]) <= as_of:
        raise ValueError("Invalid coverage dates")
    return tuple(scope[k] for k in sorted(SCOPE_FIELDS))


def _contains(scope, day):
    return scope["first"] <= day <= scope["last"]


def _match(scope, event):
    return all(
        scope[k] == event[k] for k in ("instrument_id", "board", "ticker", "isin")
    ) and _contains(scope, event["registry_close_date"])


def _require_disjoint(scopes):
    for i, current in enumerate(scopes):
        for other in scopes[:i]:
            same_key = all(other[k] == current[k] for k in ("instrument_id", "board"))
            ambiguous_code = (
                other["ticker"] == current["ticker"]
                and other["board"] == current["board"]
            )
            if (
                (same_key or ambiguous_code)
                and current["first"] <= other["last"]
                and other["first"] <= current["last"]
            ):
                raise ValueError("Overlapping historical identities")


def _visible_events(revisions, scopes, as_of):
    latest = {}
    for event in revisions:
        if _day(event["dividend_knowledge_date"]) > as_of:
            raise ValueError("Use an as-of review without later revisions")
        if sum(_match(s, event) for s in scopes) != 1:
            raise ValueError("Event outside requested coverage")
        key = (event["instrument_id"], event["board"], event["source_event_id"])
        old = latest.get(key)
        if (
            old is None
            or old["dividend_knowledge_date"] < event["dividend_knowledge_date"]
        ):
            latest[key] = event
    return list(latest.values())


def covered_export(
    contributions,
    *,
    as_of,
    requested,
    ledger,
    expected_sha256,
    documents,
    coverage,
    expected_coverage_sha256,
):
    """Require two separate reviewer pins and an externally requested period per listing.

    Coverage is defined by the register date. A cancellation is a known event,
    never proof of a zero-event window. No inference about adjusted shares.
    """
    scopes = list(requested)
    keys = [_scope(s, as_of) for s in scopes]
    if not scopes or len(keys) != len(set(keys)):
        raise ValueError("Missing or repeated request")
    _require_disjoint(scopes)
    if coverage.is_symlink() or not coverage.is_file():
        raise ValueError("Require a regular coverage file")
    raw = coverage.read_bytes()
    if hashlib.sha256(raw).hexdigest() != expected_coverage_sha256:
        raise ValueError("Changed coverage inventory")
    inventory = json.loads(raw)
    if (
        not isinstance(inventory, dict)
        or set(inventory) != {"as_of", "ledger_sha256", "listings"}
        or inventory["as_of"] != as_of.isoformat()
        or inventory["ledger_sha256"] != expected_sha256
        or not isinstance(inventory["listings"], list)
    ):
        raise ValueError("Incomplete coverage header")

    rows = tuple(contributions)
    report = reviewed_export(
        rows,
        as_of=as_of,
        requested_tickers={s["ticker"] for s in scopes},
        ledger=ledger,
        expected_sha256=expected_sha256,
        documents=documents,
    )
    if report["blocked"]:
        raise ValueError("Unresolved nominal evidence")
    latest = _visible_events(report["revisions"], scopes, as_of)
    assigned = {ref for event in report["revisions"] for ref in event["evidence_ids"]}
    for row in rows:
        # A generic dt is not evidence that a row falls outside a register-date window.
        day = row.registry_close_date
        for scope in scopes:
            if row.ticker != scope["ticker"] or row.is_forecast:
                continue
            if (
                day is None or _contains(scope, day.isoformat())
            ) and row.evidence_id not in assigned:
                raise ValueError("Unreviewed source candidate in requested period")
    seen = set()
    zeros = []
    for record in inventory["listings"]:
        if not isinstance(record, dict) or set(record) != {
            "scope",
            "event_ids",
            "proofs",
        }:
            raise ValueError("Malformed coverage row")
        scope = record["scope"]
        key = _scope(scope, as_of)
        if key in seen or key not in keys:
            raise ValueError("Unexpected or duplicate coverage")
        seen.add(key)
        if (
            not isinstance(record["proofs"], dict)
            or set(record["proofs"]) != PROOF_FIELDS
        ):
            raise ValueError("Missing independent period evidence")
        _verify_documents(record["proofs"], documents)
        relevant = [event for event in latest if _match(scope, event)]
        ids = sorted(event["source_event_id"] for event in relevant)
        if record["event_ids"] != ids:
            raise ValueError("Declared event inventory does not reconcile")
        if any(
            event["event_status"] == "forecast"
            or (event["payment_date"] and _day(event["payment_date"]) > as_of)
            for event in relevant
        ):
            raise ValueError("Unsettled events cannot certify payment coverage")
        if not ids:
            zeros.append(scope)
    if seen != set(keys):
        raise ValueError("Uncovered requested listing")
    report.update(
        schema_version="covered_nominal_v1",
        capability="reviewed_nominal_periods",
        coverage_complete=True,
        certified_zero_events=zeros,
        coverage_sha256=expected_coverage_sha256,
        coverage=inventory["listings"],
    )
    return report
