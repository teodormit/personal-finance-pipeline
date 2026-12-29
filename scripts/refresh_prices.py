"""
Refresh official prices and print what changed for me (spec 012).

  python scripts/refresh_prices.py            # safe to run at any time
  python scripts/refresh_prices.py --dry-run  # fetch and check, store nothing

1. Copy account owners from config/accounts.yaml into silver.account_owner.
2. Fetch Eurostat's price index for Bulgaria (every category, one request, no
   personal data sent), check the answer, replace silver.price_index whole.
3. Print the 12-month result and anything that needs fixing.

run_pipeline.py runs this after every successful load. If it fails, the old
prices stay. Exit 0 = prices are current, exit 1 = not refreshed.
"""

import argparse
import io
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

URL = "https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/prc_hicp_minr"
PARAMS = {"format": "JSON", "geo": "BG", "unit": "I25", "sinceTimePeriod": "2015-01"}
TIMEOUT = (5, 30)        # seconds to connect, seconds between two pieces of the answer
STALE_AFTER_DAYS = 75    # after the end of the newest month; releases normally lag 15-55 days
SHOW_FROM_EUR = 200      # smaller changes are not worth a line
STEADY_MONTHS = 8        # higher than a year ago in 8 of 12 months = a habit, not one purchase


# --------------------------------------------------------------------------- #
# Prices: fetch -> parse -> check -> store
# --------------------------------------------------------------------------- #
def fetch() -> dict:
    response = requests.get(URL, params=PARAMS, timeout=TIMEOUT)
    response.raise_for_status()
    return response.json()


def parse(payload: dict) -> tuple[datetime, list[tuple[str, str, float]]]:
    """Return (release time, [(code, first day of month, index value)]).

    Eurostat numbers the values code by code, month by month: with 143 months,
    value 0 is the first code's first month and value 143 the second code's.
    That only works if every other dimension holds a single member.
    """
    size = dict(zip(payload["id"], payload["size"]))
    if any(n != 1 for name, n in size.items() if name not in ("coicop18", "time")):
        raise ValueError(f"expected one country and one unit, got {size}")

    def members(dimension: str) -> list[str]:
        index = payload["dimension"][dimension]["category"]["index"]
        return sorted(index, key=index.get)

    codes, months = members("coicop18"), members("time")
    rows = [
        (codes[int(k) // len(months)], months[int(k) % len(months)] + "-01", value)
        for k, value in payload["value"].items()
        if value  # Eurostat writes 0 where a category had no price that month
    ]
    return datetime.fromisoformat(payload["updated"]), rows


def check(rows: list, held_rows: int, held_month: date | None) -> None:
    """Raise if this answer must not replace what we hold.

    Eurostat answers "200 OK" with no values for a wrong code or unit, so an
    empty or shrunken answer is a failure even when the request succeeded.
    """
    if not any(code == "TOTAL" for code, _, _ in rows):
        raise ValueError("no TOTAL series in the answer")
    newest = max(month for _, month, _ in rows)
    if held_month and newest < held_month.isoformat():
        raise ValueError(f"answer ends in {newest[:7]}, we already hold {held_month:%Y-%m}")
    if len(rows) < 0.9 * held_rows:
        raise ValueError(f"answer has {len(rows):,} values, we hold {held_rows:,}")


def store_prices(conn, released: datetime, rows: list) -> None:
    """Replace the whole series. The caller commits."""
    cur = conn.cursor()
    cur.execute("DELETE FROM silver.price_index")
    lines = "".join(f"{code}\t{month}\t{value}\t{released.isoformat()}\n" for code, month, value in rows)
    cur.copy_expert(
        "COPY silver.price_index (coicop_code, month, index_value, released_at) FROM STDIN",
        io.StringIO(lines),
    )
    cur.execute("ANALYZE silver.price_index")  # new contents: let Postgres plan the views well


def refresh_prices(conn, payload: dict, dry_run: bool = False) -> str:
    """Check the answer and store it if it is a new release. The caller commits."""
    released, rows = parse(payload)
    cur = conn.cursor()
    cur.execute("SELECT count(*), max(month), max(released_at) FROM silver.price_index")
    held_rows, held_month, held_release = cur.fetchone()
    check(rows, held_rows, held_month)
    summary = f"{len(rows):,} values through {max(m for _, m, _ in rows)[:7]}, released {released:%Y-%m-%d}"
    if released == held_release and len(rows) == held_rows:
        return f"Prices already current: {summary}"
    if dry_run:
        return f"Would store {summary}"
    store_prices(conn, released, rows)
    return f"Stored {summary}"


# --------------------------------------------------------------------------- #
# Owners
# --------------------------------------------------------------------------- #
def sync_owners(conn, owners: dict) -> None:
    """Add or update accounts; never delete, so a half-empty config loses nothing."""
    rows = [
        (account, owner, cfg.get("comparable_from"))
        for owner, cfg in owners.items()
        for account in cfg.get("accounts") or []
    ]
    conn.cursor().executemany(
        """
        INSERT INTO silver.account_owner (account_name, owner, comparable_from)
        VALUES (%s, %s, %s)
        ON CONFLICT (account_name) DO UPDATE
        SET owner = EXCLUDED.owner, comparable_from = EXCLUDED.comparable_from
        """,
        rows,
    )


# --------------------------------------------------------------------------- #
# What the owner reads
# --------------------------------------------------------------------------- #
def _eur(value) -> str:
    return f"€{value:,.0f}"


def _pct(value) -> str:
    return f"{100 * value:+.1f}%"


def result_lines(conn) -> list[str]:
    """The newest 12 months per owner, in a few lines."""
    cur = conn.cursor()
    cur.execute(
        """
        SELECT DISTINCT ON (owner)
               owner, month, my_inflation, official_inflation, pay_growth, real_pay_growth, comparable
        FROM gold.pay_vs_prices
        ORDER BY owner, month DESC
        """
    )
    out = []
    for owner, month, mine, official, pay, real_pay, comparable in cur.fetchall():
        cur.execute(
            "SELECT subcategory, last_year, my_prices, my_choices, this_year, months_higher"
            " FROM gold.spending_12_months WHERE owner = %s AND month = %s",
            (owner, month),
        )
        rows = cur.fetchall()
        last, prices, choices, spent = (sum(row[i] for row in rows) for i in (1, 2, 3, 4))
        out.append(f"{owner}: 12 months to {month:%b %Y} against the 12 before, refunds subtracted")
        out.append(f"  Same life costs  {_eur(last)} -> {_eur(last + prices)}  ({_pct(mine)}; at official inflation {_pct(official)})")
        if not comparable:
            out.append("  Your choices     not shown: part of this period was recorded differently (comparable_from)")
            continue
        out.append(f"  You spent        {_eur(spent)}: your choices {'added' if choices > 0 else 'took off'} {_eur(abs(choices))}")
        changes = sorted(
            ((row[0], row[3], row[5]) for row in rows if abs(row[3]) >= SHOW_FROM_EUR),
            key=lambda change: change[1], reverse=True,
        )
        up = [
            f"{name} +{change:,.0f} ({'steady, ' if n >= STEADY_MONTHS else ''}{n} of 12 months)"
            for name, change, n in changes if change > 0
        ]
        down = [f"{name} {change:,.0f}" for name, change, _ in reversed(changes) if change < 0]
        out.append(f"  Up               {' | '.join(up[:3]) or 'nothing above ' + _eur(SHOW_FROM_EUR)}")
        out.append(f"  Down             {' | '.join(down[:3]) or 'nothing above ' + _eur(SHOW_FROM_EUR)}")
        if pay is not None:
            out.append(f"  Pay              {_pct(pay)} against prices {_pct(mine)}: {_pct(real_pay)} in real terms")
        cur.execute(
            """
            SELECT sum(t.amount_abs_eur) FILTER (WHERE m.coicop_code <> 'EXCLUDED') / sum(t.amount_abs_eur)
            FROM silver.transactions t
            JOIN silver.account_owner a USING (account_name)
            LEFT JOIN silver.category_mapping m USING (subcategory)
            WHERE a.owner = %s AND t.transaction_type = 'EXPENSE'
              AND t.transaction_date >= %s::date - interval '11 months'
              AND t.transaction_date <  %s::date + interval '1 month'
            """,
            (owner, month, month),
        )
        out.append(f"  Covers           {100 * (cur.fetchone()[0] or 0):.0f}% of expenses (the rest is marked EXCLUDED: loans, investments, transfers, ...)")
    return out or ["No 12-month result yet: it needs two full years of spending and prices for both."]


def problem_lines(conn, today: date) -> list[str]:
    """Everything that would make the result wrong or late, each with its fix."""
    cur = conn.cursor()
    out = []
    cur.execute("SELECT max(month) FROM silver.price_index")
    newest = cur.fetchone()[0]
    if newest is None:
        return ["No official prices stored yet: run this script again when Eurostat answers."]
    month_end = (newest + timedelta(days=32)).replace(day=1) - timedelta(days=1)
    if (today - month_end).days > STALE_AFTER_DAYS:
        out.append(f"Prices are old: the newest month is {newest:%Y-%m}. Check whether Eurostat moved the dataset (URL in this script).")

    # Compare with the newest category month and ignore TOTAL, because Eurostat
    # publishes an early TOTAL about two weeks before the categories.
    cur.execute(
        """
        WITH followed AS (
            SELECT m.coicop_code, string_agg(DISTINCT m.subcategory, '; ') AS subcategories, max(p.month) AS last_month
            FROM silver.category_mapping m
            LEFT JOIN silver.price_index p USING (coicop_code)
            WHERE m.coicop_code <> 'EXCLUDED'
            GROUP BY m.coicop_code
        )
        SELECT coicop_code, subcategories, last_month FROM followed
        WHERE last_month IS NULL
           OR last_month < (SELECT max(last_month) FROM followed WHERE coicop_code <> 'TOTAL')
        ORDER BY 1
        """
    )
    for code, subcategories, last_month in cur.fetchall():
        state = f"ends in {last_month:%Y-%m}" if last_month else "has no prices"
        out.append(f"Price code {code} {state}, which holds back the whole result. Give {subcategories} another coicop_code in silver.category_mapping.")

    cur.execute(
        """
        SELECT t.subcategory, count(*), sum(t.amount_abs_eur) FROM silver.transactions t
        LEFT JOIN silver.category_mapping m USING (subcategory)
        WHERE t.transaction_type = 'EXPENSE' AND m.coicop_code IS NULL
          AND t.transaction_date > (SELECT max(transaction_date) FROM silver.transactions) - 730
        GROUP BY 1 ORDER BY 3 DESC
        """
    )
    for name, n, total in cur.fetchall():
        out.append(f"'{name}' has no price code ({n} rows, {_eur(total)} in two years). Set coicop_code in silver.category_mapping.")

    cur.execute(
        """
        SELECT count(DISTINCT t.account_name), count(*) FROM silver.transactions t
        LEFT JOIN silver.account_owner a USING (account_name)
        WHERE a.owner IS NULL
        """
    )
    accounts, n = cur.fetchone()
    if n:
        out.append(f"{accounts} account(s) have no owner, so {n} rows are left out. Add them under 'owners' in config/accounts.yaml.")
    return out


# --------------------------------------------------------------------------- #
def main() -> int:
    parser = argparse.ArgumentParser(description="Refresh official prices and print the 12-month result.")
    parser.add_argument("--dry-run", action="store_true", help="Fetch and check, store nothing")
    args = parser.parse_args()

    from utils.config import ACCOUNTS_FILE, load_owners
    from utils.db_connector import get_db_connector

    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")  # Windows consoles cannot print the euro sign otherwise

    conn = get_db_connector().connect()
    exit_code = 0
    try:
        # load_owners() falls back to the template's fictional names; those must never reach the table.
        if ACCOUNTS_FILE.exists() and not args.dry_run:
            with conn:
                sync_owners(conn, load_owners())
        try:
            with conn:
                print(f"[PRICES] {refresh_prices(conn, fetch(), args.dry_run)}")
        except (requests.RequestException, ValueError, KeyError) as e:
            print(f"[PRICES] NOT refreshed, old prices kept. {type(e).__name__}: {str(e)[:200]}")
            exit_code = 1
        print("\n" + "\n".join(result_lines(conn)))
        problems = problem_lines(conn, date.today())
        print("\n".join(f"  ! {p}" for p in problems) or "  Nothing to fix")
    finally:
        conn.close()
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
