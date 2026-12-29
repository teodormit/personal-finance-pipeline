"""Spec 012: reading Eurostat's answer, refusing bad ones, and never blocking a load."""

from __future__ import annotations

import subprocess
import sys
from datetime import date
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import refresh_prices  # noqa: E402
import run_pipeline  # noqa: E402


def _payload(values: dict, codes=("CP01", "TOTAL"), months=("2026-10", "2026-11"), units=1) -> dict:
    """A Eurostat answer in miniature: values are numbered code by code, month by month."""
    return {
        "updated": "2026-12-17T11:00:00+0100",
        "id": ["freq", "unit", "coicop18", "geo", "time"],
        "size": [1, units, len(codes), 1, len(months)],
        "dimension": {
            "coicop18": {"category": {"index": {c: i for i, c in enumerate(codes)}}},
            "time": {"category": {"index": {m: i for i, m in enumerate(months)}}},
        },
        "value": values,
    }


def test_parse_puts_each_value_on_its_code_and_month():
    released, rows = refresh_prices.parse(_payload({"0": 101.0, "1": 102.0, "2": 201.0, "3": 202.0}))
    assert released.date() == date(2026, 12, 17)
    assert rows == [
        ("CP01", "2026-10-01", 101.0), ("CP01", "2026-11-01", 102.0),
        ("TOTAL", "2026-10-01", 201.0), ("TOTAL", "2026-11-01", 202.0),
    ]


def test_parse_keeps_gaps_as_gaps_and_drops_zeros():
    # Value 0 is missing and value 1 is 0.0: neither is a price.
    _, rows = refresh_prices.parse(_payload({"1": 0.0, "3": 202.0}))
    assert rows == [("TOTAL", "2026-11-01", 202.0)]


def test_parse_refuses_an_answer_that_mixes_units():
    with pytest.raises(ValueError, match="one country and one unit"):
        refresh_prices.parse(_payload({"0": 1.0}, units=2))


@pytest.mark.parametrize(
    "rows, held_rows, held_month, message",
    [
        ([], 0, None, "no TOTAL"),
        ([("CP01", "2026-11-01", 100.0)], 0, None, "no TOTAL"),
        ([("TOTAL", "2025-12-01", 100.0)], 1, date(2026, 11, 1), "ends in 2025-12"),
        ([("TOTAL", "2026-11-01", 100.0)], 10, date(2026, 11, 1), "we hold 10"),
    ],
    ids=["empty 200 OK", "category without TOTAL", "frozen old dataset", "shrunken answer"],
)
def test_check_refuses_broken_answers(rows, held_rows, held_month, message):
    with pytest.raises(ValueError, match=message):
        refresh_prices.check(rows, held_rows, held_month)


def test_check_accepts_the_first_load_and_a_newer_month():
    rows = [("TOTAL", "2026-10-01", 100.0), ("TOTAL", "2026-11-01", 101.0)]
    refresh_prices.check(rows, 0, None)
    refresh_prices.check(rows, 1, date(2026, 10, 1))


def test_sync_owners_passes_owner_and_start_month():
    conn = MagicMock()
    refresh_prices.sync_owners(conn, {
        "me": {"accounts": ["A", "B"], "comparable_from": date(2025, 1, 1)},
        "partner": {"accounts": ["C"]},
        "empty": {"accounts": None},
    })
    rows = conn.cursor.return_value.executemany.call_args.args[1]
    assert rows == [("A", "me", date(2025, 1, 1)), ("B", "me", date(2025, 1, 1)), ("C", "partner", None)]


@pytest.mark.parametrize(
    "outcome",
    [{"return_value": MagicMock(returncode=1)}, {"side_effect": subprocess.TimeoutExpired("x", 120)}],
    ids=["fails", "hangs"],
)
def test_a_failed_refresh_never_raises_into_the_load(outcome, capsys):
    with patch.object(run_pipeline.subprocess, "run", **outcome) as run:
        run_pipeline._refresh_prices_after_load()
    assert run.call_args.kwargs["timeout"] == 120
    assert "the load is fine" in capsys.readouterr().out


def test_blueprint_and_migration_hold_the_same_sql():
    migration = ROOT / "scripts" / "sql" / "migrations" / "013_personal_inflation.sql"
    if not migration.exists():
        pytest.skip("migrations are private (gitignored); nothing to compare in a public clone")

    def block(path: Path) -> str:
        text = path.read_text(encoding="utf-8")
        return text[text.index("-- >>> spec 012"):text.index("-- <<< spec 012")]

    assert block(migration) == block(ROOT / "docs" / "postgres_init_blueprint.sql")
