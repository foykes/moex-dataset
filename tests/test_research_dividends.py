from datetime import date
from hashlib import sha256

import pytest

from research_export.dividends import read_contributions, reconcile

HEADER = "ticker,page_url,Дата объявления дивиденда,Дата закрытия реестра,Дивиденд,event_status,revision_id,currency\n"
URL = "https://www.dohod.ru/ik/analytics/dividend/aaa"
ROW = f'AAA,{URL},02.01.2025,04.01.2025,"2,10",approved,old,RUB\n'
MOEX = "ISIN,TRADE_CODE,dt,value,currency\nXX,AAA,2025-01-04,2.1,RUR\n"
AS_OF = date(2025, 1, 10)


def read(tmp_path, text, family="dohod"):
    path = tmp_path / (family + ".csv")
    raw = text.encode("utf-8-sig")
    path.write_bytes(raw)
    result = read_contributions(
        path, family=family, expected_sha256=sha256(raw).hexdigest()
    )
    assert path.read_bytes() == raw
    return result


def test_reconcile_preserves_duplicate_and_revised_evidence(tmp_path):
    changed = ROW.replace("2,10", "2,20").replace("approved,old", "cancelled,new")
    rows = read(tmp_path, HEADER + ROW + ROW + changed) + read(tmp_path, MOEX, "moex")
    result = reconcile(rows, as_of=AS_OF, requested_tickers=["AAA", "BBB"])
    assert result["capability"] == "source_only"
    assert result["missing_source_tickers"] == ["BBB"]
    assert result["coverage_complete"] is False
    assert result["realized"] == result["certified_zero_events"] == []
    facts = result["evidence"]
    assert len(set(f["evidence_id"] for f in facts)) == len(facts) == 4
    assert facts[0]["original"]["Дивиденд"] == "2,10"
    assert facts[2]["revision_id"] == "new"
    assert facts[3]["unverified_dt"] == "2025-01-04"
    assert facts[3]["registry_close_date"] is None
    assert facts[3]["currency"] == "RUB"
    assert all(
        f[k] is None
        for f in facts
        for k in ("payment_date", "eligibility_date", "ex_date")
    )
    assert result["counts"]["duplicate_candidate"] == 2
    assert result["counts"]["cross_source_candidate"] == 4
    assert result["counts"]["conflicting_nominal"] == 4
    assert result["counts"]["cancelled"] == 1
    with pytest.raises(ValueError, match="Repeated"):
        reconcile(rows * 2, as_of=AS_OF, requested_tickers=[])


def test_forecast_missing_dates_and_no_currency(tmp_path):
    rows = read(
        tmp_path,
        HEADER
        + f"AAA,{URL},,04.02.2025 (прогноз),1,,,\n"
        + f"AAA,{URL},,,0,,,\n"
        + f"AAA,{URL},08.01.2025,04.01.2025,3,,,\n",
    )
    result = reconcile(
        rows + read(tmp_path, MOEX, "moex"), as_of=AS_OF, requested_tickers=[]
    )
    flags = result["counts"]
    assert flags["forecast"] == flags["future_source_date"] == 1
    assert flags["missing_source_date"] == flags["late_announcement"] == 1
    assert flags["incomparable_currency"] == 2
    assert "conflicting_nominal" not in flags
    assert result["realized"] == []


@pytest.mark.parametrize(
    "text",
    [
        HEADER + ROW.strip() + ",unexpected",
        HEADER + ROW.replace("04.01", "30.02"),
        HEADER + ROW.replace("2,10", "NaN"),
        HEADER + ROW.replace("2,10", "-1"),
        HEADER + ROW.replace(URL, "https://dohod.ru.example.org"),
        HEADER.replace("ticker", "ticker,ticker"),
        MOEX,
    ],
)
def test_bad_input_rejected(tmp_path, text):
    with pytest.raises(ValueError):
        read(tmp_path, text)


def test_tamper(tmp_path):
    read(tmp_path, MOEX, "moex")
    with pytest.raises(ValueError, match="SHA-256"):
        read_contributions(
            tmp_path / "moex.csv", family="moex", expected_sha256="0" * 64
        )


def reviewed_case(tmp_path):
    from research_export.dividends.reviewed import PROOFS

    rows = read(tmp_path, HEADER + ROW) + read(tmp_path, MOEX, "moex")
    document = tmp_path / "notice"
    document.write_bytes(b"synthetic reviewed nominal event and settlement evidence")
    digest = sha256(document.read_bytes()).hexdigest()
    event = dict(
        source_event_id="evt1",
        revision_id="old",
        event_status="realized",
        instrument_id="ID1",
        board="TQBR",
        ticker="AAA",
        isin="XX",
        valid_from="2020-01-01",
        valid_to="2025-12-31",
        dividend_knowledge_date="2025-01-02",
        announcement_date="2025-01-02",
        eligibility_date="2025-01-03",
        ex_date="2025-01-04",
        registry_close_date="2025-01-04",
        payment_date="2025-01-06",
        currency="RUB",
        dividend_per_share="2.10",
        dividend_share_basis="raw_share",
        evidence_ids=[r.evidence_id for r in rows],
        proofs={
            role: {
                "url": "https://example.test/notice",
                "sha256": digest,
                "locator": role,
            }
            for role in PROOFS | {"cash_payment"}
        },
    )
    return rows, event, {digest: document}


def apply_ledger(tmp_path, rows, events, docs, day=AS_OF):
    import json
    from research_export.dividends import reviewed_export

    ledger = tmp_path / "ledger.json"
    ledger.write_text(json.dumps(events))
    return reviewed_export(
        rows,
        as_of=day,
        requested_tickers=["AAA", "BBB"],
        ledger=ledger,
        expected_sha256=sha256(ledger.read_bytes()).hexdigest(),
        documents=docs,
    )


def test_reviewed_nominal_without_coverage_or_adjusted_claim(tmp_path):
    rows, event, docs = reviewed_case(tmp_path)
    assert not apply_ledger(tmp_path, rows, [event], docs, date(2025, 1, 5))["realized"]
    result = apply_ledger(tmp_path, rows, [event], docs)
    assert result["realized"][0]["instrument_key"] == "ID1::TQBR"
    assert result["realized"][0]["dividend_per_share"] == "2.10"
    assert "research_dividend_per_share" not in result["realized"][0]
    assert not result["coverage_complete"] and result["certified_zero_events"] == []
    assert result["missing_source_tickers"] == ["BBB"]
    next(iter(docs.values())).write_bytes(b"changed")
    with pytest.raises(ValueError, match="document"):
        apply_ledger(tmp_path, rows, [event], docs)


@pytest.mark.parametrize(
    "changes",
    [
        {"payment_date": None},
        {"payment_date": "2025-01-03"},
        {"announcement_date": "2025-01-05"},
        {"valid_from": "2025-01-03"},
        {"isin": "other"},
        {"currency": "USD"},
        {"dividend_per_share": "20.1"},
        {"dividend_share_basis": "research_share"},
        {"proofs": {}},
        {"evidence_ids": []},
        {"event_status": "pending"},
        {"revision_id": "replacement"},
        {"ex_date": "2025-01-03"},
    ],
)
def test_bad_event_fails_closed(tmp_path, changes):
    rows, event, docs = reviewed_case(tmp_path)
    with pytest.raises(ValueError):
        apply_ledger(tmp_path, rows, [{**event, **changes}], docs)


def test_cancellation_precedes_status_filter_and_ties_fail(tmp_path):
    rows, event, docs = reviewed_case(tmp_path)
    cancellation = {
        **event,
        "revision_id": "rev2",
        "dividend_knowledge_date": "2025-01-08",
        "event_status": "cancelled",
        "payment_date": None,
        "proofs": {k: v for k, v in event["proofs"].items() if k != "cash_payment"},
        "evidence_ids": [rows[1].evidence_id],
    }
    chain = [cancellation, event]
    assert (
        len(apply_ledger(tmp_path, rows, chain, docs, date(2025, 1, 7))["realized"])
        == 1
    )
    assert not apply_ledger(tmp_path, rows, chain, docs)["realized"]
    cancellation["dividend_knowledge_date"] = "2025-01-02"
    with pytest.raises(ValueError, match="Ambiguous"):
        apply_ledger(tmp_path, rows, chain, docs)


def test_no_silent_conflict_or_promoted_forecast(tmp_path):
    rows, event, docs = reviewed_case(tmp_path)
    extra = read(tmp_path, HEADER + ROW.replace("2,10", "3,10"))
    result = apply_ledger(tmp_path, rows + extra, [event], docs)
    assert result["blocked"] and not result["realized"]
    forecasts = read(
        tmp_path, HEADER + ROW.replace("04.01.2025", "04.01.2025 (прогноз)")
    )
    event["evidence_ids"] = [forecasts[0].evidence_id]
    with pytest.raises(ValueError, match="forecast"):
        apply_ledger(tmp_path, forecasts, [event], docs)


def test_late_initial_terms_and_future_revision(tmp_path):
    rows, event, docs = reviewed_case(tmp_path)
    with pytest.raises(ValueError, match="too late"):
        apply_ledger(
            tmp_path, rows, [{**event, "dividend_knowledge_date": "2025-01-05"}], docs
        )
    extra = read(tmp_path, HEADER + ROW.replace("2,10", "3,10").replace("old", "new"))
    correction = {
        **event,
        "revision_id": "new",
        "dividend_knowledge_date": "2025-01-09",
        "dividend_per_share": "3.10",
        "evidence_ids": [extra[0].evidence_id],
    }
    chain = [event, correction]
    early = apply_ledger(tmp_path, rows + extra, chain, docs, date(2025, 1, 7))
    # The conflicting row was already public but no correction had been approved.
    original = apply_ledger(tmp_path, rows, [event], docs, date(2025, 1, 7))
    assert original["realized"][0]["dividend_per_share"] == "2.10"
    before = apply_ledger(tmp_path, rows + extra, [event], docs, date(2025, 1, 7))
    assert before["blocked"] and not before["realized"]
    assert early["blocked"] == before["blocked"]
    assert not early["realized"]
    late = apply_ledger(tmp_path, rows + extra, chain, docs)
    assert late["realized"][0]["dividend_per_share"] == "3.10"


def covered_case(tmp_path, issue=""):
    import json
    from research_export.dividends import covered_export
    from research_export.dividends.coverage import PROOF_FIELDS

    rows, event, docs = reviewed_case(tmp_path)
    scope = dict(
        instrument_id="ID1",
        board="TQBR",
        ticker="AAA",
        isin="XX",
        first="2025-01-01",
        last="2025-01-10",
    )
    empty = {**scope, "ticker": "BBB", "instrument_id": "ID2", "isin": "YY"}
    if issue == "ticker_change":
        empty = {**scope, "ticker": "PREV", "first": "2024-12-01", "last": "2024-12-31"}
    if issue == "case":
        empty["ticker"] = "bbb"
    if issue == "unverified_date":
        rows += read(
            tmp_path,
            MOEX.replace("AAA", "BBB").replace("2025-01-04", "2014-12-01"),
            "moex",
        )
    if issue == "overlap":
        empty["instrument_id"] = "ID1"
    if issue == "unsettled":
        event["payment_date"] = "2025-02-01"
    if issue == "moex_only":
        rows = rows[1:]
        event["evidence_ids"] = event["evidence_ids"][1:]
    if issue in {"unassigned", "unknown_date"}:
        more = ROW.replace(
            "04.01.2025", "" if issue == "unknown_date" else "08.01.2025"
        )
        rows = rows + read(tmp_path, HEADER + more)
    ledger = tmp_path / "revisions.json"
    ledger.write_text(json.dumps([] if issue == "false_zero" else [event]))
    pin = sha256(ledger.read_bytes()).hexdigest()
    proof = event["proofs"]["historical_listing"]
    records = [
        dict(scope=s, event_ids=ids, proofs={role: proof for role in PROOF_FIELDS})
        for s, ids in [(scope, ["evt1"]), (empty, [])]
    ]
    if issue == "missing":
        records.pop()
    if issue == "duplicate":
        records.append(records[1])
    if issue == "no_proof":
        records[1]["proofs"].pop("period_inventory")
    if issue in {"wrong_ids", "false_zero"}:
        records[0]["event_ids"] = []
    if issue == "unexpected_id":
        records[1]["event_ids"] = ["unknown"]
    if issue == "changed_isin":
        records[0]["scope"] = {**scope, "isin": "YY"}
    proof_file = tmp_path / "periods.json"
    proof_file.write_text(
        json.dumps(
            dict(
                as_of=str(AS_OF),
                ledger_sha256="b" * 64 if issue == "wrong_ledger" else pin,
                listings=records,
            )
        )
    )
    cover_pin = sha256(proof_file.read_bytes()).hexdigest()
    return covered_export(
        rows,
        as_of=AS_OF,
        requested=[scope, empty],
        ledger=ledger,
        expected_sha256=pin,
        documents=docs,
        coverage=proof_file,
        expected_coverage_sha256=("0" * 64 if issue == "tamper" else cover_pin),
    )


@pytest.mark.parametrize("kind", ["", "moex_only", "ticker_change"])
def test_declared_coverage_and_zero_with_evidence(tmp_path, kind):
    report = covered_case(tmp_path, kind)
    assert report["coverage_complete"]
    assert report["capability"] == "reviewed_nominal_periods"
    assert len(report["realized"]) == 1
    assert report["certified_zero_events"][0]["ticker"] == (
        "PREV" if kind == "ticker_change" else "BBB"
    )
    assert report["realized"][0]["dividend_share_basis"] == "raw_share"


@pytest.mark.parametrize(
    "kind",
    [
        "missing",
        "duplicate",
        "no_proof",
        "wrong_ids",
        "unsettled",
        "unassigned",
        "unknown_date",
        "unexpected_id",
        "wrong_ledger",
        "changed_isin",
        "false_zero",
        "tamper",
        "unverified_date",
        "case",
        "overlap",
    ],
)
def test_bad_coverage_cannot_attest_zero(tmp_path, kind):
    with pytest.raises(ValueError):
        covered_case(tmp_path, kind)


def test_declared_forecast_cannot_be_promoted(tmp_path):
    header = HEADER.strip() + ",is_forecast\n"
    assert read(tmp_path, header + ROW.strip() + ",1\n")[0].is_forecast
    with pytest.raises(ValueError):
        read(tmp_path, header + ROW.strip() + ",maybe\n")
    with pytest.raises(ValueError):
        read(tmp_path, HEADER + ROW.replace("https://", "https://user@"))


def test_cross_date_evidence_conflict(tmp_path):
    rows, event, docs = reviewed_case(tmp_path)
    other = read(tmp_path, MOEX.replace("01-04", "01-06"), "moex")
    event["evidence_ids"] = [rows[0].evidence_id, other[0].evidence_id]
    with pytest.raises(ValueError):
        apply_ledger(tmp_path, rows[:1] + other, [event], docs)


def test_versioned_export(tmp_path):
    import json
    from research_export.dividends.export import publish

    rows, event, docs = reviewed_case(tmp_path)
    report = apply_ledger(tmp_path, (rows[1], rows[0]), [event], docs)
    hashes = {r.family: r.file_sha256 for r in rows}
    settings = dict(source_hashes=hashes, requested_tickers=["AAA", "BBB"], as_of=AS_OF)
    out = tmp_path / "release.json"
    with pytest.raises(ValueError):
        publish({**report, "coverage_complete": True}, out, **settings)
    pin = publish(tmp_path, out, **settings)
    assert pin == publish(tmp_path, tmp_path / "other.json", **settings)
    doc = json.loads(out.read_bytes())
    assert doc["export_id"] == pin
    assert doc["result"]["capability"] == "source_only"
    assert not doc["result"]["realized"]
    with pytest.raises(ValueError):
        publish(tmp_path, out, **settings)
    ledger = tmp_path / "ledger.json"
    pin2 = publish(
        tmp_path,
        tmp_path / "verified.json",
        review=dict(
            ledger=ledger,
            expected_sha256=sha256(ledger.read_bytes()).hexdigest(),
            documents=docs,
        ),
        **settings,
    )
    assert pin2 != pin
    assert json.loads((tmp_path / "verified.json").read_bytes())["result"] == report
    hashes["moex"] = "0" * 64
    with pytest.raises(ValueError):
        publish(tmp_path, tmp_path / "bad.json", **settings)
