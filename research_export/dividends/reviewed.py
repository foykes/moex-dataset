"""Apply a separately reviewed, hash-pinned event ledger to source contributions."""

import hashlib
import json
from collections import defaultdict
from datetime import date
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlsplit

from .review import reconcile

TOLERANCE = Decimal("1e-12")
TIMING = (
    "announcement_date",
    "eligibility_date",
    "ex_date",
    "registry_close_date",
    "payment_date",
)
PROOFS = {
    "historical_listing",
    "entitlement",
    "publication",
    "raw_share_amount",
    "revision_history",
}
FIELDS = {
    "source_event_id",
    "revision_id",
    "event_status",
    "instrument_id",
    "board",
    "ticker",
    "isin",
    "valid_from",
    "valid_to",
    "dividend_knowledge_date",
    "currency",
    "dividend_per_share",
    "dividend_share_basis",
    "evidence_ids",
    "proofs",
    *TIMING,
}


def _day(token):
    parsed = date.fromisoformat(token)
    if token != parsed.isoformat():
        raise ValueError("Noncanonical review date.")
    return parsed


def _check_proofs(proofs, documents, paid):
    required = PROOFS | ({"cash_payment"} if paid else set())
    if not isinstance(proofs, dict) or set(proofs) != required:
        raise ValueError("Incomplete review evidence.")
    _verify_documents(proofs, documents)


def _verify_documents(proofs, documents):
    for ref in proofs.values():
        if not isinstance(ref, dict) or set(ref) != {"url", "sha256", "locator"}:
            raise ValueError("Missing source locator.")
        url = urlsplit(ref["url"])
        if (
            url.scheme != "https"
            or not url.hostname
            or url.username is not None
            or url.password is not None
            or not ref["locator"].strip()
        ):
            raise ValueError("Invalid source locator.")
        digest = ref["sha256"]
        path = documents.get(digest)
        if (
            path is None
            or path.is_symlink()
            or not path.is_file()
            or not path.stat().st_size
        ):
            raise ValueError("Missing review document.")
        if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
            raise ValueError("Changed review document.")


def _validate(event, by_id, documents):
    if not isinstance(event, dict) or set(event) != FIELDS:
        raise ValueError("Incomplete event revision.")
    for field in (
        "instrument_id",
        "board",
        "ticker",
        "isin",
        "source_event_id",
        "revision_id",
    ):
        value = event[field]
        if (
            not isinstance(value, str)
            or not value.strip()
            or value != value.strip()
            or "::" in value
        ):
            raise ValueError("Invalid historical listing or event key.")
    status = event["event_status"]
    if status not in {"realized", "forecast", "cancelled"}:
        raise ValueError("Unresolved event status.")
    paid = status == "realized"
    _check_proofs(event["proofs"], documents, paid)
    if event["currency"] != "RUB" or event["dividend_share_basis"] != "raw_share":
        raise ValueError("Require verified nominal RUB per raw share.")
    if not isinstance(event["dividend_per_share"], str):
        raise ValueError("Amounts must use decimal text.")
    amount = Decimal(event["dividend_per_share"])
    if not amount.is_finite() or amount < 0 or (paid and not amount):
        raise ValueError("Invalid nominal amount.")
    start, end = _day(event["valid_from"]), _day(event["valid_to"])
    known = _day(event["dividend_knowledge_date"])
    announcement, eligible, ex, record = (_day(event[k]) for k in TIMING[:4])
    if not (
        start <= announcement <= eligible < ex
        and eligible <= record
        and max(record, ex) <= end
        and announcement <= known
    ):
        raise ValueError("Invalid entitlement or announcement chronology.")
    if (
        event["ticker"] != event["ticker"].upper()
        or event["board"] != event["board"].upper()
    ):
        raise ValueError("Require normalized ticker and board.")
    if paid:
        if not event["payment_date"] or _day(event["payment_date"]) < max(record, ex):
            raise ValueError("Missing or early payment.")
    elif event["payment_date"] is not None:
        raise ValueError("Unpaid revision must not claim payment.")
    ids = event["evidence_ids"]
    if not isinstance(ids, list) or not ids or len(ids) != len(set(ids)):
        raise ValueError("Missing or duplicate evidence links.")
    for ref in ids:
        row = by_id.get(ref)
        if (
            row is None
            or row.ticker != event["ticker"]
            or row.isin
            and row.isin != event["isin"]
            or row.source_event_id
            and row.source_event_id != event["source_event_id"]
            or row.revision_id
            and row.revision_id != event["revision_id"]
            or row.instrument_id
            and row.instrument_id != event["instrument_id"]
            or row.currency
            and row.currency != event["currency"]
            or row.registry_close_date
            and row.registry_close_date != record
            or row.unverified_dt
            and row.unverified_dt != record
            or row.announcement_date
            and row.announcement_date != announcement
            or row.is_forecast
            and status != "forecast"
            or row.event_status in ("cancelled", "canceled", "отменён", "отменен")
            and status != "cancelled"
            or abs(row.dividend_per_share - amount) > TOLERANCE
        ):
            raise ValueError("Conflicting contribution or forecast.")
    return known


def reviewed_export(
    contributions,
    *,
    as_of: date,
    requested_tickers,
    ledger: Path,
    expected_sha256: str,
    documents: dict[str, Path],
):
    """The independent pin attests to manual interpretation of the cited documents."""
    if ledger.is_symlink() or not ledger.is_file():
        raise ValueError("Expected a regular ledger")
    raw = ledger.read_bytes()
    if hashlib.sha256(raw).hexdigest() != expected_sha256:
        raise ValueError("Changed event ledger.")
    decisions = json.loads(raw)
    if not isinstance(decisions, list):
        raise ValueError("Expected reviewed event revisions.")
    requested_tickers = set(requested_tickers)
    rows = tuple(contributions)
    report = reconcile(rows, as_of=as_of, requested_tickers=requested_tickers)
    by_id = {row.evidence_id: row for row in rows}
    chains = defaultdict(list)
    assigned = {}
    visible_links = set()
    for event in decisions:
        known = _validate(event, by_id, documents)
        if event["ticker"] not in requested_tickers:
            raise ValueError("Unrequested event ticker.")
        instrument = event["instrument_id"] + "::" + event["board"]
        key = instrument, event["source_event_id"]
        for ref in event["evidence_ids"]:
            if assigned.setdefault(ref, key) != key:
                raise ValueError("Source contribution reused across events.")
        # A later resolution cannot release an earlier disputed observation.
        if known <= as_of:
            visible_links.update(event["evidence_ids"])
        chains[key].append((known, event))
    realized = []
    blocked = []
    for key, chain in sorted(chains.items()):
        if (
            len({d for d, _ in chain}) != len(chain)
            or len({e["revision_id"] for _, e in chain}) != len(chain)
            or len({e["isin"] for _, e in chain}) != 1
        ):
            raise ValueError("Ambiguous event revision order or identity.")
        first_day, first = min(chain, key=lambda pair: pair[0])
        if first_day > _day(first["eligibility_date"]):
            raise ValueError("Initial terms published too late.")
        visible = [(day, e) for day, e in chain if day <= as_of]
        if not visible:
            continue
        _, chosen = max(visible, key=lambda pair: pair[0])
        if chosen["event_status"] != "realized" or _day(chosen["payment_date"]) > as_of:
            continue
        # A same-day unassigned row may be an unresolved correction or special dividend.
        unresolved = [
            row.evidence_id
            for row in rows
            if row.ticker == chosen["ticker"]
            and not row.is_forecast
            and row.evidence_id not in visible_links
            and (row.announcement_date is None or row.announcement_date <= as_of)
            and (row.registry_close_date or row.unverified_dt)
            == _day(chosen["registry_close_date"])
        ]
        if unresolved:
            blocked.append(
                {"instrument_key": key[0], "event": key[1], "unresolved": unresolved}
            )
            continue
        realized.append(
            {
                **chosen,
                "instrument_key": key[0],
                "is_forecast": False,
                "source_reference": "sha256:" + expected_sha256,
                "source_family": "reviewed",
            }
        )
    report.update(
        schema_version="reviewed_nominal_v1",
        ledger_sha256=expected_sha256,
        revisions=decisions,
        realized=realized,
        blocked=blocked,
    )
    return report
