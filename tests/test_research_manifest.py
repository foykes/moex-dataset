"""Synthetic inputs. No network or indicator calculation."""

import csv
import json

import pytest

from research_export import manifest


@pytest.fixture
def root(tmp_path):
    examples = {
        "instruments": ["ABC", "TESTID", "TQBR", "Акции", "iss_index"],
        "daily": [
            10,
            10,
            10,
            10,
            100,
            10,
            "2020-01-03 00:00:00",
            "2020-01-03 23:59:59",
            "ABC",
            42,
        ],
        "dates": [0, "ABC", "2012-01-03", ""],
        "moex": ["TESTID", "ABC", "2020-01-15", "4", "RUB"],
        "dohod": [
            0,
            "",
            "02.03.2027 (прогноз)",
            "",
            "3",
            "https://example.invalid/?password=secret",
            "ABC",
        ],
    }
    for role, row in examples.items():
        with (tmp_path / (role + ".csv")).open(
            "w", encoding="utf-8", newline=""
        ) as stream:
            writer = csv.writer(stream)
            writer.writerow(
                manifest.HEADERS[role] + (["RSI14"] if role == "daily" else [])
            )
            writer.writerow(row)
    return tmp_path


def test_reproducibility_and_scope(root):
    out = root / "a.json"
    pin = manifest.publish(root, out)
    assert manifest.publish(root, root / "b.json") == pin
    body = json.loads(out.read_bytes())
    assert (
        body["files"]["daily"]["first"]
        == body["files"]["daily"]["last"]
        == "2020-01-03"
    )
    assert body["evidence"]["daily"]["tickers"] == 1
    assert body["evidence"]["dohod"]["forecast_markers"] == 1
    assert not any(body["capabilities"].values())
    assert not any(
        text in out.read_text()
        for text in ("password", "secret", "example.invalid", str(root))
    )
    body["generated_at"] = "2026-03-01T10:00:00+00:00"
    out.write_bytes(manifest._encode(body) + b"\n")
    assert manifest.verify(root, out, pin) == pin
    with pytest.raises(ValueError):
        manifest.verify(root, out, "a" * 64)
    with pytest.raises(ValueError):
        manifest.verify(root, out, pin, talib_version="0.8.3")
    with pytest.raises(ValueError):
        manifest.publish(root, out)
    body["capabilities"]["strict_daily_ready"] = True
    out.write_bytes(manifest._encode(body) + b"\n")
    with pytest.raises(ValueError):
        manifest.verify(root, out, pin)


def test_missing_indicator_is_explicit(root):
    path = root / "daily.csv"
    path.write_text(path.read_text().replace(",RSI14", "").replace(",42", ""))
    result = manifest.inventory(root)
    assert "missing_rsi" in result["warnings"]
    assert result["rsi"]["mode"] == "absent"
    assert not result["capabilities"]["mechanics_import_ready"]


@pytest.mark.parametrize("role", manifest.HEADERS)
def test_byte_changes(root, role):
    out = root / "a.json"
    pin = manifest.publish(root, out)
    path = root / (role + ".csv")
    path.write_bytes(path.read_bytes().replace(b"\r\n", b"\n"))
    with pytest.raises(ValueError):
        manifest.verify(root, out, pin)


@pytest.mark.parametrize(
    "name,before,after",
    [
        ("instruments", "Акции", "Облигации"),
        ("daily", "ABC", "XYZ"),
        ("daily", "RSI14", "close"),
        ("daily", "RSI14", "token"),
        ("daily", "00:00:00", "00:00:00Z"),
        ("daily", ",42", ",42,extra"),
        ("dates", "2012-01-03", "2012-13-03"),
        ("dates", "ABC", "XYZ"),
        ("moex", "dt", "date"),
        ("dohod", "02.03.2027", "02.13.2027"),
    ],
)
def test_reject_bad_inputs(root, name, before, after):
    path = root / (name + ".csv")
    path.write_text(path.read_text().replace(before, after))
    with pytest.raises(ValueError):
        manifest.publish(root, root / "out.json")
    assert not (root / "out.json").exists()


def test_link_and_write_failure(root, monkeypatch):
    target = root / "daily.csv"
    target.rename(root / "daily_copy.csv")
    target.symlink_to(root / "daily_copy.csv")
    with pytest.raises(ValueError):
        manifest.inventory(root)
    target.unlink()
    (root / "daily_copy.csv").rename(target)

    def fail(source, destination):
        raise OSError("storage failure")

    monkeypatch.setattr(manifest.os, "link", fail)
    with pytest.raises(OSError):
        manifest.publish(root, root / "out.json")
    assert not (root / "out.json").exists()


def test_change_during_read(root, monkeypatch):
    monkeypatch.setattr(manifest, "_hash", lambda _: "a" * 64)
    with pytest.raises(ValueError, match="changed during inventory"):
        manifest.publish(root, root / "out.json")


@pytest.mark.parametrize(
    "options", [dict(daily_commit="unknown"), dict(talib_version="token")]
)
def test_reject_arbitrary_metadata(root, options):
    with pytest.raises(ValueError):
        manifest.inventory(root, **options)
