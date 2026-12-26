"""Read the two producer CSV schemas without rewriting either input."""

from __future__ import annotations

import csv
import hashlib
import io
import re
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit

Family = Literal["moex", "dohod"]
ANNOUNCED = "Дата объявления дивиденда"
REGISTER = "Дата закрытия реестра"
FORECAST = re.compile(r"\s*\(прогноз\)\s*$", re.I)
SCHEMAS = {
    "moex": {"ISIN", "TRADE_CODE", "dt", "value", "currency"},
    "dohod": {"ticker", "page_url", ANNOUNCED, REGISTER, "Дивиденд"},
}


@dataclass(frozen=True)
class Contribution:
    family: Family
    file_sha256: str
    row_number: int
    original: tuple[tuple[str, str], ...]
    ticker: str
    isin: str | None
    announcement_date: date | None
    registry_close_date: date | None
    unverified_dt: date | None
    dividend_per_share: Decimal
    currency: str | None
    source_reference: str
    is_forecast: bool
    event_status: str
    revision_id: str | None
    source_event_id: str | None
    instrument_id: str | None

    @property
    def evidence_id(self) -> str:
        return f"{self.family}:{self.file_sha256}:{self.row_number}"


def _day(text: str, fmt: str) -> date | None:
    token = FORECAST.sub("", text.strip())
    if not token:
        return None
    parsed = datetime.strptime(token, fmt)
    if parsed.strftime(fmt) != token:
        raise ValueError(f"Noncanonical source date {text!r}")
    return parsed.date()


def _parse(
    family: Family, digest: str, number: int, row: dict[str, str]
) -> Contribution:
    moex = family == "moex"
    ticker = row["TRADE_CODE" if moex else "ticker"].strip().upper()
    currency = row.get("currency", "").strip().upper()
    currency = {"RUR": "RUB"}.get(currency, currency)
    if currency and not re.fullmatch("[A-Z]{3}", currency):
        raise ValueError(f"Invalid currency at row {number}")
    amount = Decimal(row["value" if moex else "Дивиденд"].strip().replace(",", "."))
    if not ticker or not amount.is_finite() or amount < 0:
        raise ValueError(f"Invalid ticker or nominal amount at row {number}")
    source = row.get("page_url", "").strip()
    url = urlsplit(source)
    if not moex and (
        url.scheme != "https"
        or url.hostname not in ("www.dohod.ru", "dohod.ru")
        or url.username is not None
        or url.password is not None
    ):
        raise ValueError(f"Missing Dohod source at row {number}")
    declared = row.get("is_forecast", "").strip().casefold()
    if declared not in ("", "no", "false", "0", "yes", "true", "1"):
        raise ValueError(f"Unknown forecast flag at row {number}")
    forecast = declared in ("yes", "true", "1") or any(
        "прогноз" in v.casefold() or "forecast" in v.casefold() for v in row.values()
    )
    status = row.get("event_status", "").strip().casefold() or "unverified"
    return Contribution(
        family,
        digest,
        number,
        tuple(row.items()),
        ticker,
        row.get("ISIN", "").strip() or None,
        _day(row.get(ANNOUNCED, ""), "%d.%m.%Y"),
        _day(row.get(REGISTER, ""), "%d.%m.%Y"),
        _day(row.get("dt", ""), "%Y-%m-%d"),
        amount,
        currency or None,
        f"sha256:{digest}#row={number}" if moex else source,
        forecast,
        status,
        row.get("revision_id", "").strip() or None,
        row.get("source_event_id", "").strip() or None,
        row.get("instrument_id", "").strip() or None,
    )


def read_contributions(
    path: Path, *, family: Family, expected_sha256: str
) -> tuple[Contribution, ...]:
    """The row number is a logical CSV record number, starting at one after the header."""
    if path.is_symlink() or not path.is_file():
        raise ValueError("Require regular source CSV")
    raw = path.read_bytes()
    actual = hashlib.sha256(raw).hexdigest()
    if actual != expected_sha256:
        raise ValueError("Source SHA-256 mismatch.")
    rows = csv.DictReader(io.StringIO(raw.decode("utf-8-sig"), newline=""), strict=True)
    names = rows.fieldnames or []
    if (
        family not in SCHEMAS
        or not SCHEMAS[family] <= set(names)
        or any(name != name.strip() for name in names)
        or len(names) != len({name.casefold() for name in names})
        or any(
            name.casefold() in {"is_forecast", "event_status"}
            and name != name.casefold()
            for name in names
        )
    ):
        raise ValueError("Missing or duplicated source fields.")
    result = []
    for number, row in enumerate(rows, 1):
        if None in row or None in row.values():
            raise ValueError(f"Malformed source record {number}")
        result.append(_parse(family, actual, number, row))
    return tuple(result)
