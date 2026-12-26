"""Offline route checks. All values here are artificial."""

import hashlib
import json
from urllib.parse import parse_qs, urlparse

import pytest

from research_export.board_routes import plan_daily_requests

COLS = ["boardid", "market", "secid", "engine", "currencyid", "is_traded"]
STOCK = ["TQBR", "shares", "CODE-1", "stock", "RUB", 0]
OTC = ["MTQR", "shares", "CODE-1", "otc", "RUB", 1]


def plan(raw=None, **options):
    if raw is None:
        raw = json.dumps({"boards": {"columns": COLS, "data": [STOCK, OTC]}}).encode()
    params = dict(
        expected_sha256=hashlib.sha256(raw).hexdigest(),
        secid="CODE-1",
        engine="otc",
        market="shares",
        board="MTQR",
        start_date="2020-01-01",
        end_date="2024-12-30",
        candle_start=500,
        history_start=200,
    )
    return plan_daily_requests(raw, **{**params, **options})


@pytest.mark.parametrize("engine,board", [("stock", "TQBR"), ("otc", "MTQR")])
def test_routes_match_evidence_even_for_inactive_board(engine, board):
    result = plan(engine=engine, board=board)
    candle, history = (urlparse(result[key]) for key in ("candles", "history"))
    prefix = f"/engines/{engine}/markets/shares/boards/{board}/securities/CODE-1"
    assert candle.path == "/iss" + prefix + "/candles.csv"
    assert history.path == "/iss/history" + prefix + ".json"
    for item in (candle, history):
        assert item.netloc == "iss.moex.com" and item.scheme == "https"
        query = parse_qs(item.query)
        assert query["from"] == ["2020-01-01"]
        assert query["till"] == ["2024-12-30"]
    assert parse_qs(candle.query)["start"] == ["500"]
    assert parse_qs(candle.query)["interval"] == ["24"]
    assert parse_qs(history.query)["start"] == ["200"]
    assert parse_qs(history.query)["tradingsession"] == ["3"]


@pytest.mark.parametrize(
    "field,value",
    [
        ("engine", "stock"),
        ("board", "TQBR"),
        ("market", "bonds"),
        ("secid", "WRONG"),
        ("secid", "A/../B"),
        ("secid", "GRNT?start=20"),
        ("secid", ".."),
        ("secid", "code-1"),
        ("engine", []),
        ("start_date", "20240101"),
        ("end_date", "2019-12-31"),
        ("end_date", None),
        ("history_start", False),
        ("candle_start", -1),
        ("history_start", 0.5),
        ("expected_sha256", "b" * 64),
    ],
)
def test_request_parameters(field, value):
    with pytest.raises(ValueError):
        plan(**{field: value})


@pytest.mark.parametrize(
    "rows",
    [
        [],
        [STOCK],
        [OTC, OTC],
        [OTC, OTC[:-1]],
        ["abcdef"],
        [{}],
        [[*OTC[:4], "USD", 1]],
        [[*OTC[:3], "stock", "RUB", 1]],
        [OTC, ["MTQR", "shares", "OTHER", "otc", "RUB", 0]],
    ],
)
def test_bad_row(rows):
    with pytest.raises(ValueError):
        plan(json.dumps({"boards": {"columns": COLS, "data": rows}}).encode())


@pytest.mark.parametrize(
    "data",
    [
        b"{}",
        b"[]",
        b'{"boards":{},"boards":{}}',
        b'{"boards":{"columns":["x","x"],"data":[]}}',
        b"not-json",
    ],
)
def test_bad_envelope(data):
    with pytest.raises(ValueError):
        plan(data)
