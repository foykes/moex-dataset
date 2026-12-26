"""Offline inventory for the five U01 CSV roles. No collection or recalculation."""

import argparse
import csv
import hashlib
import io
import json
import os
import re
import tempfile
from datetime import UTC, date, datetime
from pathlib import Path

DAILY = "open close high low value volume begin end ticker".split()
INDICATORS = set(
    """
BBANDS_upperband BBANDS_middleband BBANDS_lowerband DEMA EMA HT_TRENDLINE KAMA
MA MIDPOINT MIDPRICE SAR SAREXT T3 TEMA TRIMA WMA ADX ADXR APO AROON_down AROON_up
AROONOSC BOP CCI CMO DX MACD_real MACD_signal MACD_hist MACDEXT_real MACDEXT_signal
MACDEXT_hist MACDFIX_real MACDFIX_signal MACDFIX_hist MFI MINUS_DI MINUS_DM MOM
PLUS_DI PLUS_DM PPO ROC ROCP ROCR ROCR100 RSI14 STOCH_slowk STOCH_slowd STOCHF_fastk
STOCHF_fastd STOCHRSI_fastk STOCHRSI_fastd TRIX ULTOSC WILLR ATR NATR TRANGE AD
ADOSC OBV AVGPRICE MEDPRICE TYPPRICE WCLPRICE HT_DCPERIOD HT_DCPHASE HT_PHASOR_inphase
HT_PHASOR_quadrature HT_SINE_sine HT_SINE_leadsine HT_TRENDMODE LINEARREG
LINEARREG_ANGLE LINEARREG_INTERCEPT LINEARREG_SLOPE STDDEV TSF VAR
""".split()
)
HEADERS = {
    "instruments": [
        "TRADE_CODE",
        "ISIN",
        "PRIMARY_BOARDID",
        "SUPERTYPE",
        "selection_source",
    ],
    "dates": ["", "TRADE_CODE", "issue_date", "stopped_date"],
    "daily": DAILY,
    "dohod": [
        "",
        "Дата объявления дивиденда",
        "Дата закрытия реестра",
        "Год для учета дивиденда",
        "Дивиденд",
        "page_url",
        "ticker",
    ],
    "moex": ["ISIN", "TRADE_CODE", "dt", "value", "currency"],
}
DATE_FIELD = {
    "instruments": None,
    "dates": "issue_date",
    "daily": "begin",
    "moex": "dt",
    "dohod": "Дата закрытия реестра",
}


def _encode(value):
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode()


def _hash(path):
    if path.is_symlink() or not path.is_file():
        raise ValueError("A local regular file is required")
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _headers(role, columns):
    if not columns or len(columns) != len(set(columns)):
        raise ValueError(f"Missing or duplicate {role} columns")
    required = HEADERS[role]
    extra = INDICATORS if role == "daily" else set()
    if not set(required).issubset(columns) or not set(columns) <= set(required) | extra:
        raise ValueError(f"Unsupported {role} schema")


def _day(role, token):
    if role == "daily":
        stamp = datetime.fromisoformat(token)
        if stamp.tzinfo or stamp.isoformat(" ", timespec="seconds") != token:
            raise ValueError("Expected local session timestamp")
        return stamp.date().isoformat()
    if role == "dohod":
        token = token.removesuffix(" (прогноз)").strip()
        if not token:
            return None
        parsed = datetime.strptime(token, "%d.%m.%Y")
        if parsed.strftime("%d.%m.%Y") != token:
            raise ValueError("Invalid registry date")
        return parsed.date().isoformat()
    if not token and role == "moex":
        return None
    if date.fromisoformat(token).isoformat() != token:
        raise ValueError("Invalid reference date")
    return token


def _scan(role, stream):
    reader = csv.reader(stream, strict=True)
    columns = next(reader, [])
    _headers(role, columns)
    idx = {key: i for i, key in enumerate(columns)}
    ticker = idx["ticker" if role in {"daily", "dohod"} else "TRADE_CODE"]
    field = DATE_FIELD[role]
    first = last = None
    codes = set()
    rows = forecasts = missing_date = rsi_count = 0
    for rows, row in enumerate(reader, 1):
        if len(row) != len(columns):
            raise ValueError(f"Wrong {role} width on row {rows}")
        code = row[ticker]
        if not code or code != code.strip().upper():
            raise ValueError(f"Invalid ticker on {role} row {rows}")
        if role in {"instruments", "dates"} and code in codes:
            raise ValueError("Duplicate reference code")
        codes.add(code)
        if role == "instruments":
            if row[idx["SUPERTYPE"]] not in ("Акции", "Депозитарные расписки") or row[
                idx["selection_source"]
            ] not in ("iss_index", "previous_watch_only"):
                raise ValueError("Unapproved instrument class or origin")
        elif role == "daily":
            if "RSI14" in idx and row[idx["RSI14"]]:
                rsi_count += 1
        elif role == "dohod":
            forecasts += int(any("прогноз" in cell.casefold() for cell in row))
        if field:
            day = _day(role, row[idx[field]])
            if day is None:
                missing_date += 1
            else:
                first = day if first is None else min(day, first)
                last = day if last is None else max(day, last)
    if not rows:
        raise ValueError(f"Empty {role} file")
    info = {"columns": columns, "rows": rows, "first": first, "last": last}
    detail = {
        "name": role + ".csv",
        "source_schema": role + "_csv_v1",
        "tickers": len(codes),
        "coverage_field": field,
        "missing_dates": missing_date,
    }
    if role == "daily":
        detail.update(supplied_rsi_rows=rsi_count, rsi_column="RSI14" in idx)
    if role == "dohod":
        detail["forecast_markers"] = forecasts
    return info, detail, codes


def _inspect(role, path):
    if path.is_symlink() or not path.is_file():
        raise ValueError("A local regular file is required")
    digest = hashlib.sha256()
    with tempfile.TemporaryFile() as sealed:
        with path.open("rb") as source:
            while chunk := source.read(1024 * 1024):
                digest.update(chunk)
                sealed.write(chunk)
        size = sealed.tell()
        sealed.seek(0)
        with io.TextIOWrapper(sealed, encoding="utf-8-sig", newline="") as stream:
            info, detail, codes = _scan(role, stream)
    info.update(bytes=size, sha256=digest.hexdigest())
    return info, detail, codes


def inventory(root, *, daily_commit=None, talib_version=None):
    """Describe actual CSV bytes. A commit or version is an external declaration."""
    if root.is_symlink() or not root.is_dir():
        raise ValueError("Invalid source directory")
    if daily_commit is not None and not re.fullmatch("[0-9a-f]{40}", daily_commit):
        raise ValueError("Expected an exact commit")
    if talib_version is not None and not re.fullmatch(
        r"[0-9]+\.[0-9]+\.[0-9]+", talib_version
    ):
        raise ValueError("Expected a numeric TA-Lib release")
    files, evidence, codes = {}, {}, {}
    for role in HEADERS:
        files[role], evidence[role], codes[role] = _inspect(
            role, root / (role + ".csv")
        )
    if (
        codes["instruments"] != codes["dates"]
        or not codes["daily"] <= codes["instruments"]
    ):
        raise ValueError("Inconsistent daily or reference scope")
    for role, info in files.items():
        if _hash(root / (role + ".csv")) != info["sha256"]:
            raise ValueError("Source changed during inventory")
    warnings = [
        "current_universe",
        "uncertified_calendar",
        "unverified_dividends",
        "unverified_adjustments",
        "historical_identity_unknown",
    ]
    if (
        not evidence["daily"]["rsi_column"]
        or not evidence["daily"]["supplied_rsi_rows"]
    ):
        warnings.append("missing_rsi")
    elif evidence["daily"]["supplied_rsi_rows"] < files["daily"]["rows"]:
        warnings.append("incomplete_or_warmup_rsi")
    if codes["instruments"] - codes["daily"]:
        warnings.append("missing_histories")
    if evidence["dohod"]["forecast_markers"]:
        warnings.append("includes_forecasts")
    return {
        "schema": "moex_research_export_v1",
        "packager": "csv_inventory_v1",
        "repository": "foykes/moex-dataset",
        "daily_commit": daily_commit,
        "files": files,
        "evidence": evidence,
        "warnings": sorted(warnings),
        "rsi": {
            "implementation": "tech.py:talib.RSI",
            "period": 14,
            "input": "close",
            "basis": "iss_candles_unverified",
            "group": "ticker",
            "order": "begin",
            "talib_version": talib_version,
            "mode": "legacy" if evidence["daily"]["rsi_column"] else "absent",
        },
        "selection": {
            "source": "current_snapshot",
            "classes": ["equity", "depositary_receipt"],
            "fields": ["TRADE_CODE", "ISIN", "PRIMARY_BOARDID"],
            "watch_only_eligible": False,
        },
        "dividends": {
            "moex": "dt_unknown_currency_as_supplied",
            "dohod": "registry_date_with_forecast_markers_currency_unknown",
            "realized_policy": "none_admitted",
            "missing": [
                "verified_identity",
                "ex_date",
                "payment_date",
                "known_at",
                "revision_history",
            ],
        },
        "capabilities": {
            "mechanics_import_ready": False,
            "strict_daily_ready": False,
            "strict_adjusted_price_ready": False,
            "strict_dividend_ready": False,
        },
    }


def publish(root, output, **settings):
    if output.exists() or output.is_symlink() or output.parent.is_symlink():
        raise ValueError("Use a new local manifest path")
    material = inventory(root, **settings)
    export_id = hashlib.sha256(_encode(material)).hexdigest()
    document = {
        **material,
        "export_id": export_id,
        "generated_at": datetime.now(UTC).isoformat(),
    }
    with tempfile.TemporaryDirectory(dir=output.parent) as tmp:
        path = Path(tmp) / "manifest.json"
        path.write_bytes(_encode(document) + b"\n")
        os.link(path, output)
    return export_id


def verify(root, path, expected, **settings):
    if path.is_symlink() or not path.is_file():
        raise ValueError("Require a regular manifest file")
    body = path.read_bytes()
    doc = json.loads(body)
    if not isinstance(doc, dict) or body != _encode(doc) + b"\n":
        raise ValueError("Noncanonical manifest")
    stamp = doc.pop("generated_at", None)
    if not isinstance(stamp, str) or datetime.fromisoformat(stamp).tzinfo != UTC:
        raise ValueError("Invalid generation time")
    if (
        doc.pop("export_id", None) != expected
        or hashlib.sha256(_encode(doc)).hexdigest() != expected
    ):
        raise ValueError("Manifest identity mismatch")
    if _encode(inventory(root, **settings)) != _encode(doc):
        raise ValueError("Files or settings differ from manifest")
    return expected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--daily-commit")
    parser.add_argument("--talib-version")
    parser.add_argument("--verify", metavar="EXPECTED_EXPORT_ID")
    args = parser.parse_args()
    settings = dict(daily_commit=args.daily_commit, talib_version=args.talib_version)
    if args.verify is None:
        print(publish(args.root, args.output, **settings))
    else:
        print(verify(args.root, args.output, args.verify, **settings))


if __name__ == "__main__":
    main()
