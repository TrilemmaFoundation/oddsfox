from __future__ import annotations

import csv
import json
import re
from datetime import datetime
from decimal import Decimal
from pathlib import Path


PROJECT = Path(__file__).resolve().parents[2]
REFERENCE = PROJECT / "data_reference"
TIMESTAMP = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}:[0-9]{2}"
    r"(?:\.[0-9]+)?(?:Z|[+-][0-9]{2}(?::?[0-9]{2})?)"
)
FIXED_POINT = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)")


def timestamp(value: str) -> int:
    if not isinstance(value, str) or not TIMESTAMP.fullmatch(value):
        raise ValueError(f"Invalid timestamp with timezone: {value}")
    return int(datetime.fromisoformat(value).timestamp())


def exact_decimal(value, field: str, *, precision: int, scale: int) -> Decimal:
    wire = str(value).strip(" \t\r\n")
    if not FIXED_POINT.fullmatch(wire):
        raise ValueError(f"{field} is not a fixed-point decimal")
    whole, _, fraction = wire.lstrip("+-").partition(".")
    if len(whole.lstrip("0")) > precision - scale or len(fraction.rstrip("0")) > scale:
        raise ValueError(f"{field} does not fit decimal({precision}, {scale}) exactly")
    return Decimal(wire)


def competition() -> dict:
    config = json.loads((REFERENCE / "world_cup_2026.json").read_text())
    with (REFERENCE / config["fixtures_csv"]).open(newline="") as records:
        fixtures = list(csv.DictReader(records))
    expected = set(range(1, config["fixture_count"] + 1))
    if (
        len(fixtures) != len(expected)
        or len({row["fixture_id"] for row in fixtures if row["fixture_id"]}) != len(expected)
        or {int(row["match_number"]) for row in fixtures} != expected
    ):
        raise ValueError(
            "Invalid fixture reference: match IDs and numbers must be unique and complete"
        )
    config["fixtures"] = fixtures
    return config
