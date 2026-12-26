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
