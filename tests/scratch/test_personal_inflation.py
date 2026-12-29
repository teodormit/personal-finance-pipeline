"""
Spec 012 on the scratch database: the three gold views on numbers worked out by hand.

The example (two full years, one owner):
  Groceries  EUR 100 a month in 2024, 120 in 2025, price +10%
  Fuel       EUR  50 a month in 2024,   0 in 2025, price +20%
  One EUR 20 grocery refund in March 2025. Official inflation +5%.
  Wage       EUR 1,000 a month in 2024, 1,100 in 2025.

12 months to December 2025:
  last year   12 x 100 + 12 x 50             = 1,800
  my prices   1,200 x 10% + 600 x 20%        =   240   -> my inflation 13.33%
  official    1,800 x 5%                     =    90
  this year   12 x 120 - 20                  = 1,420
  my choices  1,420 - (1,800 + 240)          =  -620

Every test runs in one transaction that is rolled back, so the other scratch
tests never see these rows.
"""

from __future__ import annotations

import uuid
from datetime import date, datetime, timezone

import pytest

pytestmark = pytest.mark.scratch

ACCOUNT = "Synthetic Inflation Account"
RELEASED = datetime(2026, 1, 20, tzinfo=timezone.utc)


def _add(cur, day: date, subcategory: str, amount: float, type_="EXPENSE", income_type=None, account=ACCOUNT):
    signed = -amount if type_ == "EXPENSE" else amount
    cur.execute(
        """
        INSERT INTO silver.transactions
            (transaction_hash, transaction_date, transaction_type, amount, amount_abs, currency,
             amount_eur, amount_abs_eur, subcategory, income_type, account_name,
             year, month, quarter, year_month, day_of_week, week_of_year, is_weekend)
        VALUES (%s, %s, %s, %s, %s, 'EUR', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (uuid.uuid4().hex, day, type_, signed, amount, signed, amount, subcategory, income_type, account,
         day.year, day.month, (day.month - 1) // 3 + 1, f"{day:%Y-%m}", day.weekday(),
         day.isocalendar()[1], day.weekday() >= 5),
    )


@pytest.fixture
def cur(db):
    conn = db.connect()
    try:
        c = conn.cursor()
        c.execute("DELETE FROM silver.transactions")
        c.execute("DELETE FROM silver.price_index")
        c.execute("DELETE FROM silver.account_owner")
        c.execute("INSERT INTO silver.account_owner VALUES (%s, 'me', '2024-01-01')", (ACCOUNT,))
        c.execute("UPDATE silver.category_mapping SET coicop_code = 'EXCLUDED'")
        c.execute("UPDATE silver.category_mapping SET coicop_code = 'CP01'    WHERE subcategory = 'Groceries'")
        c.execute("UPDATE silver.category_mapping SET coicop_code = 'CP07222' WHERE subcategory = 'Fuel'")
        for month in range(1, 13):
            for code, now in (("CP01", 110), ("CP07222", 120), ("TOTAL", 105)):
                for year, value in ((2024, 100), (2025, now)):
                    c.execute("INSERT INTO silver.price_index VALUES (%s, %s, %s, %s)",
                              (code, date(year, month, 1), value, RELEASED))
            _add(c, date(2024, month, 1), "Groceries", 100)
            _add(c, date(2024, month, 5), "Fuel", 50)
            _add(c, date(2025, month, 1), "Groceries", 120)
            _add(c, date(2024, month, 28), "Wage, invoices", 1000, "INCOME", "REAL")
            _add(c, date(2025, month, 28), "Wage, invoices", 1100, "INCOME", "REAL")
        _add(c, date(2025, 3, 9), "Groceries", 20, "INCOME", "REFUND")
        _add(c, date(2025, 12, 31), "Transfer", 500)  # excluded, but it proves December is complete
        yield c
    finally:
        conn.rollback()
        conn.close()


def _one(cur, sql, params=None):
    cur.execute(sql, params)
    return cur.fetchone()


def _newest_month(cur):
    return _one(cur, "SELECT max(month) FROM gold.spending_vs_last_year")[0]


def test_twelve_months_match_the_hand_calculation(cur):
    row = _one(cur, """
        SELECT min(month), max(month), sum(last_year), sum(my_prices), sum(official_prices),
               sum(my_choices), sum(this_year), bool_and(comparable)
        FROM gold.spending_12_months""")
    assert row[:2] == (date(2025, 12, 1), date(2025, 12, 1))
    assert [round(float(v), 2) for v in row[2:7]] == [1800, 240, 90, -620, 1420]
    assert row[7] is True


def test_a_category_bought_only_last_year_keeps_its_row(cur):
    last, prices, choices, this = _one(cur, """
        SELECT last_year, my_prices, my_choices, this_year FROM gold.spending_12_months WHERE subcategory = 'Fuel'""")
    assert [round(float(v), 2) for v in (last, prices, choices, this)] == [600, 120, -720, 0]


def test_months_higher_counts_real_increases_only(cur):
    # 120 beats last year's basket at today's prices (110) in every month but March: 120 - 20 refund = 100.
    assert _one(cur, "SELECT months_higher FROM gold.spending_12_months WHERE subcategory = 'Groceries'")[0] == 11


def test_pay_against_prices(cur):
    mine, official, pay, real, share = _one(cur, """
        SELECT my_inflation, official_inflation, pay_growth, real_pay_growth, spending_share_of_pay
        FROM gold.pay_vs_prices WHERE month = '2025-12-01'""")
    assert float(mine) == pytest.approx(240 / 1800)
    assert float(official) == pytest.approx(0.05)
    assert float(pay) == pytest.approx(0.10)
    assert float(real) == pytest.approx(1.10 / (1 + 240 / 1800) - 1)
    assert float(share) == pytest.approx(1420 / 13200)


def test_a_missing_price_holds_the_result_back_instead_of_lowering_it(cur):
    cur.execute("DELETE FROM silver.price_index WHERE coicop_code = 'CP07222' AND month = '2025-12-01'")
    assert _newest_month(cur) == date(2025, 11, 1)


def test_an_early_total_does_not_open_a_new_month(cur):
    cur.execute("INSERT INTO silver.price_index VALUES ('TOTAL', '2026-01-01', 106, %s)", (RELEASED,))
    _add(cur, date(2026, 1, 31), "Groceries", 120)
    assert _newest_month(cur) == date(2025, 12, 1)

    from refresh_prices import problem_lines

    assert problem_lines(cur.connection, date(2026, 2, 5)) == []  # normal every month, so no warning


def test_a_half_loaded_month_is_not_shown(cur):
    for code in ("CP01", "CP07222", "TOTAL"):
        cur.execute("INSERT INTO silver.price_index VALUES (%s, '2026-01-01', 130, %s)", (code, RELEASED))
    _add(cur, date(2026, 1, 15), "Groceries", 60)
    assert _newest_month(cur) == date(2025, 12, 1)
    _add(cur, date(2026, 1, 31), "Groceries", 60)
    assert _newest_month(cur) == date(2026, 1, 1)


def test_months_before_comparable_from_are_flagged(cur):
    cur.execute("UPDATE silver.account_owner SET comparable_from = '2024-06-01'")
    assert _one(cur, "SELECT bool_or(comparable) FROM gold.spending_vs_last_year WHERE month < '2025-06-01'")[0] is False
    assert _one(cur, "SELECT bool_and(comparable) FROM gold.spending_vs_last_year WHERE month >= '2025-06-01'")[0] is True
    assert _one(cur, "SELECT bool_or(comparable) FROM gold.spending_12_months")[0] is False


def test_problems_name_the_code_the_label_and_the_missing_owner(cur):
    from refresh_prices import problem_lines

    today = date(2026, 1, 25)
    assert problem_lines(cur.connection, today) == []

    cur.execute("DELETE FROM silver.price_index WHERE coicop_code = 'CP07222' AND month = '2025-12-01'")
    cur.execute("UPDATE silver.category_mapping SET coicop_code = NULL WHERE subcategory = 'Transfer'")
    _add(cur, date(2025, 12, 31), "Groceries", 10, account="Synthetic New Bank")
    text = "\n".join(problem_lines(cur.connection, today))
    assert "CP07222 ends in 2025-11" in text and "Fuel" in text
    assert "'Transfer' has no price code" in text
    assert "1 account(s) have no owner" in text
    assert "Prices are old" in "\n".join(problem_lines(cur.connection, date(2026, 6, 1)))


def test_printed_summary_says_what_the_views_say_and_stays_fast(cur):
    from refresh_prices import result_lines

    cur.execute("SET LOCAL statement_timeout = '10s'")  # joining the stacked views once took minutes
    text = "\n".join(result_lines(cur.connection))
    assert "12 months to Dec 2025" in text
    assert "€1,800 -> €2,040  (+13.3%; at official inflation +5.0%)" in text
    assert "€1,420: your choices took off €620" in text
    assert "Down             Fuel -720" in text
    assert "+10.0% against prices +13.3%: -2.9% in real terms" in text

    cur.execute("UPDATE silver.account_owner SET comparable_from = '2024-06-01'")
    text = "\n".join(result_lines(cur.connection))
    assert "Same life costs" in text and "not shown" in text and "Fuel" not in text


def test_refreshing_twice_changes_nothing_and_a_new_base_year_replaces_everything(cur):
    from refresh_prices import refresh_prices

    def payload(released, scale):
        months = [f"{y}-{m:02d}" for y in (2024, 2025) for m in range(1, 13)]
        codes = ["CP01", "CP07222", "TOTAL"]
        return {
            "updated": released,
            "id": ["coicop18", "time"], "size": [3, 24],
            "dimension": {"coicop18": {"category": {"index": {c: i for i, c in enumerate(codes)}}},
                          "time": {"category": {"index": {m: i for i, m in enumerate(months)}}}},
            "value": {str(i): scale * (100 + i % 24) for i in range(72)},
        }

    conn = cur.connection
    assert refresh_prices(conn, payload("2026-02-01T11:00:00+0100", 1)).startswith("Stored")
    assert refresh_prices(conn, payload("2026-02-01T11:00:00+0100", 1)).startswith("Prices already current")
    before = _one(cur, "SELECT sum(my_prices) FROM gold.spending_12_months")[0]
    assert refresh_prices(conn, payload("2026-03-01T11:00:00+0100", 0.5)).startswith("Stored")
    assert _one(cur, "SELECT count(*), max(index_value) FROM silver.price_index") == (72, 61.5)
    assert float(_one(cur, "SELECT sum(my_prices) FROM gold.spending_12_months")[0]) == pytest.approx(float(before))
