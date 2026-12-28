"""
Unit tests for quality.review_checks (spec 007 pre-load review queue).

Pure DataFrames, no database. Each fixture mirrors a real case from the
2026-12 load prep (names and card digits are fictional).
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from quality.review_checks import ERROR, REVIEW, ReviewContext, derive_flags  # noqa: E402

MAPPING = {
    "Bar, cafe": ("Food & Drinks", "WANT"),
    "Groceries": ("Food & Drinks", "NEED"),
    "Income": ("Income", None),
    "Wage, invoices": ("Income", None),
    "Aliments (Income)": ("Income", None),
    "Health care & doctor": ("Life & Entertainment", "WANT"),
    "Transfer": ("Transfers", "WANT"),
    "Savings": ("Investments", "WANT"),
}
OWNERS = {
    "me": {"accounts": ["Bank - Me", "Cash - Me", "Revolut - Me"], "cards": ["1111"]},
    "partner": {"accounts": ["Bank - Partner", "Revolut - Partner"], "cards": ["2222"]},
}

_counter = iter(range(10_000))


def row(date="2026-11-10", amount=-5.0, sub="Groceries", acc="Bank - Me", desc="", ttype=None,
        h=None, rid=None):
    n = next(_counter)
    return {
        "transaction_hash": h or f"h{n}",
        "transaction_date": date,
        "transaction_type": ttype or ("INCOME" if amount > 0 else "EXPENSE"),
        "amount": amount,
        "subcategory": sub,
        "account_name": acc,
        "description": desc,
        "source_record_id": rid or f"r{n}",
    }


def flags_of(rows, ctx=None):
    out = derive_flags(pd.DataFrame(rows), ctx or ReviewContext(mapping=MAPPING, owners=OWNERS))
    return out


def has(out, i, flag):
    return flag in out.iloc[i]["flag_list"]


def test_clean_row_has_no_flags():
    out = flags_of([row()])
    assert out.iloc[0]["flags"] == ""
    assert out.iloc[0]["severity"] == ""
    assert out.iloc[0]["fix_hint"] == ""


def test_empty_batch_returns_columns():
    out = derive_flags(pd.DataFrame(columns=["transaction_hash", "subcategory"]), ReviewContext())
    assert {"flag_list", "flags", "severity", "fix_hint"} <= set(out.columns)
    assert out.empty


def test_hash_collision_is_error_on_both_rows():
    # the "coffee twin": same date, amount, category and note -> same hash
    out = flags_of([row(sub="Bar, cafe", h="same"), row(sub="Bar, cafe", h="same"), row()])
    assert has(out, 0, "HASH_COLLISION_IN_BATCH") and has(out, 1, "HASH_COLLISION_IN_BATCH")
    assert not has(out, 2, "HASH_COLLISION_IN_BATCH")
    assert out.iloc[0]["severity"] == ERROR
    assert "#2" in out.iloc[0]["fix_hint"]


def test_unmapped_subcategory_is_error():
    out = flags_of([row(sub="Gifts & joy")])
    assert has(out, 0, "UNMAPPED_SUBCAT")
    assert out.iloc[0]["severity"] == ERROR


def test_unmapped_income_is_error():
    out = flags_of([row(amount=20.0, sub="Brand new income")])
    assert has(out, 0, "INCOME_UNMAPPED_REAL")


def test_record_already_in_silver_with_different_hash():
    ctx = ReviewContext(mapping=MAPPING, silver_record_hashes={"rec-1": {"old-hash"}, "rec-2": {"h-same"}})
    out = flags_of([row(rid="rec-1", h="new-hash"), row(rid="rec-2", h="h-same"), row(rid="rec-9")], ctx)
    assert has(out, 0, "RECORD_ALREADY_IN_SILVER")
    assert not has(out, 1, "RECORD_ALREADY_IN_SILVER")   # unchanged record
    assert not has(out, 2, "RECORD_ALREADY_IN_SILVER")   # never loaded
    assert out.iloc[0]["severity"] == REVIEW


def test_cross_owner_card():
    out = flags_of([
        row(acc="Cash - Me", desc="ПОС 12.00 EUR авт.код:1-SHOP/SOFIA/PAN:5169****2222/CT:"),  # partner card in my account
        row(acc="Bank - Me", desc="ПОС 12.00 EUR авт.код:1-SHOP/SOFIA/PAN:5169****1111/CT:"),  # own card
        row(acc="Revolut - Partner", amount=20.0, sub="Transfer", desc="Top-Up by *2222"),       # own card
        row(acc="Unknown acc", desc="PAN:5169****2222"),                                         # not an owner account
    ])
    assert has(out, 0, "CROSS_OWNER_CARD")
    assert not any(has(out, i, "CROSS_OWNER_CARD") for i in (1, 2, 3))


def test_card_suffix_needs_mask_prefix_and_digit_boundary():
    out = flags_of([row(acc="Cash - Me", desc="ref 22221 and 2222 without mask"),
                    row(acc="Cash - Me", desc="PAN:5169****22223")])
    assert not has(out, 0, "CROSS_OWNER_CARD") and not has(out, 1, "CROSS_OWNER_CARD")


def test_no_owners_skips_card_check():
    out = flags_of([row(acc="Cash - Me", desc="PAN:5169****2222")], ReviewContext(mapping=MAPPING))
    assert not has(out, 0, "CROSS_OWNER_CARD")


@pytest.mark.parametrize("desc", ["To EUR", "Top-Up by *2222", "029L2T12613101PR TS3 Izprateno ot Revolut,Получен"])
def test_internal_move_tagged_as_income(desc):
    out = flags_of([row(amount=100.0, sub="Income", acc="Revolut - Partner", desc=desc)])
    assert has(out, 0, "INTERNAL_MOVE_AS_INCOME")


def test_real_wage_is_not_internal_move():
    out = flags_of([row(amount=650.0, sub="Wage, invoices", desc="963FTBO26 TF2 РАБОТНА ЗАПЛАТА")])
    assert out.iloc[0]["flags"] == ""


def test_topup_tagged_as_savings_only_on_bank_account():
    out = flags_of([
        row(amount=-50.0, sub="Savings", acc="Bank - Partner",
            desc="249BATM2612500V4 AC1 ПОС 25.00 EUR авт.код:399990-Revolut**6617*/Dublin/IRL/"),
        row(amount=-50.0, sub="Savings", acc="Revolut - Partner", desc="To Спестявания с незабавен достъп"),
    ])
    assert has(out, 0, "TOPUP_AS_SAVINGS")
    assert not has(out, 1, "TOPUP_AS_SAVINGS")


def test_same_bank_ref_within_one_account_only():
    ref = "281BATM2507102IV AC1 ПОС 100.00 BGN"
    out = flags_of([
        row(acc="Bank - Me", desc=ref, amount=-10.0, sub="Groceries"),
        row(acc="Bank - Me", desc=ref, amount=-10.0, sub="Bar, cafe"),
        # ATM withdrawal: same bank text on the bank and the cash side is a legitimate pair
        row(acc="Bank - Partner", desc="249BATM26148000L AC1 АТМ 50.00 EUR", amount=-50.0, sub="Transfer"),
        row(acc="Cash - Partner", desc="249BATM26148000L AC1 АТМ 50.00 EUR", amount=50.0, sub="Transfer"),
    ])
    assert has(out, 0, "SAME_BANK_REF") and has(out, 1, "SAME_BANK_REF")
    assert not has(out, 2, "SAME_BANK_REF") and not has(out, 3, "SAME_BANK_REF")


def test_bank_fee_sharing_payment_ref_is_not_duplicate():
    out = flags_of([
        row(acc="Bank - Partner", amount=-0.13, sub="Groceries", desc="963ULM0263364358 UCH Такса за превод"),
        row(acc="Bank - Partner", amount=-24.49, sub="Groceries", desc="963ULM0263364358 MMU Единични плащания"),
    ])
    assert not has(out, 0, "SAME_BANK_REF") and not has(out, 1, "SAME_BANK_REF")


def test_transfer_pairing():
    out = flags_of([
        row(date="2026-11-01", amount=-50.0, sub="Transfer", acc="Bank - Me"),
        row(date="2026-11-03", amount=50.0, sub="Transfer", acc="Revolut - Me"),       # pairs with 0
        row(date="2026-11-01", amount=-30.0, sub="Transfer", acc="Bank - Partner"),    # counterpart is Income
        row(date="2026-11-01", amount=30.0, sub="Income", acc="Revolut - Partner"),
        row(date="2026-11-01", amount=-20.0, sub="Transfer", acc="Bank - Me"),
        row(date="2026-11-10", amount=20.0, sub="Transfer", acc="Revolut - Me"),       # outside the window
    ])
    assert not has(out, 0, "TRANSFER_UNPAIRED") and not has(out, 1, "TRANSFER_UNPAIRED")
    assert has(out, 2, "TRANSFER_UNPAIRED")
    assert not has(out, 3, "TRANSFER_UNPAIRED")   # not a transfer row
    assert has(out, 4, "TRANSFER_UNPAIRED") and has(out, 5, "TRANSFER_UNPAIRED")
    assert all(has(out, i, "TRANSFER") for i in (0, 1, 2, 4, 5))


def test_transfer_on_same_account_does_not_pair():
    out = flags_of([row(amount=-40.0, sub="Transfer", acc="Bank - Me"),
                    row(amount=40.0, sub="Transfer", acc="Bank - Me")])
    assert has(out, 0, "TRANSFER_UNPAIRED") and has(out, 1, "TRANSFER_UNPAIRED")


def test_aliments_income_variants():
    out = flags_of([row(amount=15.5, sub="Aliments (Income)")])
    assert has(out, 0, "ALIMENTS_INCOME")


def test_income_in_expense_category_is_refund_review():
    out = flags_of([row(amount=92.04, sub="Health care & doctor")])
    assert has(out, 0, "INCOME_NON_INCOME_REFUND")
    assert out.iloc[0]["severity"] == REVIEW


def test_error_wins_over_review_and_hints_join():
    out = flags_of([row(amount=100.0, sub="Income", desc="To EUR", h="x"),
                    row(amount=100.0, sub="Income", desc="To EUR", h="x")])
    assert out.iloc[0]["severity"] == ERROR
    assert out.iloc[0]["flags"] == "HASH_COLLISION_IN_BATCH,INTERNAL_MOVE_AS_INCOME"
    assert "; " in out.iloc[0]["fix_hint"]


def test_input_frame_is_not_mutated():
    df = pd.DataFrame([row()])
    derive_flags(df, ReviewContext(mapping=MAPPING))
    assert "flags" not in df.columns


# --------------------------------------------------------------------------- #
# Spec 010: source field drift
# --------------------------------------------------------------------------- #
from quality.review_checks import MIN_DRIFT_ROWS, emptied_fields, fill_rate  # noqa: E402


def _batch(n=MIN_DRIFT_ROWS, **cols):
    return pd.DataFrame({k: (v * n)[:n] for k, v in cols.items()})


def test_fill_rate_counts_blank_strings_as_empty():
    assert fill_rate(pd.Series(["a", "", "  ", None])) == 0.25


def test_field_that_emptied_is_flagged():
    batch = _batch(description=[""], currency=["EUR"])
    flagged = emptied_fields(batch, {"description": 0.9, "currency": 1.0})
    assert flagged == [("description", 0.9, 0.0)]


def test_partial_drop_above_half_is_not_flagged():
    batch = _batch(description=["x", "x", ""])          # ~2/3 filled vs 0.9 before
    assert emptied_fields(batch, {"description": 0.9}) == []


def test_accepted_rarely_filled_and_small_batches_are_ignored():
    batch = _batch(payee=[""], description=[""])
    assert emptied_fields(batch, {"payee": 0.9}) == []             # known, accepted
    assert emptied_fields(batch, {"description": 0.1}) == []       # rarely filled before
    small = _batch(n=MIN_DRIFT_ROWS - 1, description=[""])
    assert emptied_fields(small, {"description": 0.9}) == []       # too few rows
