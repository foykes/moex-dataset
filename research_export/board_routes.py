"""Plan a pair of diagnostic ISS requests from pinned board bytes. No network I/O."""

import hashlib
import json
import re
from datetime import date
from urllib.parse import urlencode

_ROUTES = {("stock", "shares", "TQBR"), ("otc", "shares", "MTQR")}
_BASE = "https://iss.moex.com/iss"
_FIELDS = {"secid", "engine", "market", "boardid", "currencyid"}


def _unique(items):
    obj = dict(items)
    if len(obj) != len(items):
        raise ValueError("Duplicate object key in board evidence")
    return obj


def _check_board(raw, expected, secid, engine, market, board):
    if type(raw) is not bytes or hashlib.sha256(raw).hexdigest() != expected:
        raise ValueError("Board evidence SHA-256 mismatch")
    try:
        table = json.loads(raw, object_pairs_hook=_unique)["boards"]
        cols, rows = table["columns"], table["data"]
    except (KeyError, TypeError, UnicodeError, json.JSONDecodeError) as exc:
        raise ValueError("Malformed ISS board evidence") from exc
    if (
        not isinstance(cols, list)
        or not all(isinstance(item, str) for item in cols)
        or len(set(cols)) != len(cols)
        or not _FIELDS.issubset(cols)
        or not isinstance(rows, list)
    ):
        raise ValueError("Missing or repeated ISS board fields")
    matches = []
    for row in rows:
        if not isinstance(row, list) or len(row) != len(cols):
            raise ValueError("Malformed ISS board row")
        entry = dict(zip(cols, row, strict=True))
        if entry["secid"] != secid:
            raise ValueError("Expected board evidence for a single requested security")
        if entry["boardid"] == board:
            matches.append(entry)
    if len(matches) != 1:
        raise ValueError("Missing or ambiguous board evidence")
    match = matches[0]
    if (
        match["engine"] != engine
        or match["market"] != market
        or match["currencyid"] not in ("SUR", "RUB")
    ):
        raise ValueError("Engine, market or currency disagrees with board evidence")


def _day(value):
    if not isinstance(value, str) or date.fromisoformat(value).isoformat() != value:
        raise ValueError("Use ISO calendar dates")
    return value


def plan_daily_requests(
    raw,
    *,
    expected_sha256,
    secid,
    engine,
    market,
    board,
    start_date,
    end_date,
    candle_start,
    history_start,
):
    """Use a single-security ISS boards response. Never infer historical membership."""
    if (
        not isinstance(secid, str)
        or not re.fullmatch(r"[A-Z0-9][A-Z0-9._-]{0,31}", secid)
        or not all(isinstance(s, str) for s in (engine, market, board))
        or (engine, market, board) not in _ROUTES
    ):
        raise ValueError("Unsupported research security or route")
    if _day(start_date) > _day(end_date):
        raise ValueError("Reversed research window")
    for offset in (candle_start, history_start):
        if type(offset) is not int or offset < 0:
            raise ValueError("Require independent nonnegative ISS page offsets")
    _check_board(raw, expected_sha256, secid, engine, market, board)
    route = f"/engines/{engine}/markets/{market}/boards/{board}/securities/{secid}"
    window = {"from": start_date, "till": end_date}
    candles = urlencode({**window, "interval": 24, "start": candle_start})
    history = urlencode(
        {**window, "tradingsession": 3, "start": history_start, "iss.meta": "off"}
    )
    return {
        "evidence_sha256": expected_sha256,
        "candles": f"{_BASE}{route}/candles.csv?{candles}",
        "history": f"{_BASE}/history{route}.json?{history}",
    }
