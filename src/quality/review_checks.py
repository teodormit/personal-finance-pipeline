"""
Pre-load review queue (spec 007).

Pure flag derivation over the batch that would be inserted into silver. No
database access here: the caller reads the lookups once (category mapping,
silver record ids, owner config) and passes them in a ReviewContext, so every
check is unit-testable with a small DataFrame.

Severity:
  ERROR  — the load would fail or produce wrong data; fix before loading.
  REVIEW — a known edge case that has bitten before; look at it, the load works.

Each flag carries a fix hint phrased as the action to take in BudgetBakers.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

import pandas as pd

ERROR = "ERROR"
REVIEW = "REVIEW"

# Order = print order. Severity and fix hint live next to each flag.
FLAGS: dict[str, tuple[str, str]] = {
    "UNMAPPED_SUBCAT": (
        ERROR, "subcategory not in silver.category_mapping: add an alias row (migration) or rename it back in the app"),
    "INCOME_UNMAPPED_REAL": (
        ERROR, "income with no category: map its subcategory first"),
    "HASH_COLLISION_IN_BATCH": (
        ERROR, "two rows with the same date+amount+category+note: make one differ in the app (e.g. note ' #2'), "
               "otherwise the whole load fails on the UNIQUE constraint"),
    "RECORD_ALREADY_IN_SILVER": (
        REVIEW, "edited in the app since it was loaded: the load updates its silver row (old values kept in the audit log)"),
    "CROSS_OWNER_CARD": (
        REVIEW, "paid with the other owner's card: move it to that owner's account or delete the copy"),
    "INTERNAL_MOVE_AS_INCOME": (
        REVIEW, "looks like a top-up or pocket withdrawal, not income: recategorise as Transfer"),
    "TOPUP_AS_SAVINGS": (
        REVIEW, "bank-to-Revolut top-up tagged Savings: counted twice once the vault move is recorded; set to Transfer"),
    "SAME_BANK_REF": (
        REVIEW, "same bank reference and amount twice on one account: possible duplicate entry"),
    "TRANSFER_UNPAIRED": (
        REVIEW, "transfer with no opposite Transfer on another account within 3 days: "
                "check the other side exists and is categorised as Transfer (external transfers are fine)"),
    "TRANSFER": (REVIEW, ""),
    "INCOME_NON_INCOME_REFUND": (REVIEW, ""),
    "ALIMENTS_INCOME": (REVIEW, ""),
}
ERROR_FLAGS = frozenset(f for f, (sev, _) in FLAGS.items() if sev == ERROR)

TRANSFER_SUBCATS = ("Transfer", "Transfer, withdraw")
ALIMENTS_SUBCATS = ("Aliments", "Aliments (Income)")
# Descriptions that mark an internal move recorded as income (Revolut / UniCredit wording).
INTERNAL_MOVE_RE = re.compile(r"^To EUR\b|Top-Up by|Izprateno ot Revolut", re.IGNORECASE)
TOPUP_TO_REVOLUT_RE = re.compile(r"Revolut\*\*")
# UniCredit reference code: first token, e.g. 281BATM2507102IV / 963FTRO26131AMXX.
BANK_REF_RE = re.compile(r"^(\d{3}[A-Z0-9]{10,})\b")
PAIR_WINDOW_DAYS = 3


@dataclass
class ReviewContext:
    """Lookups read once by the caller."""
    mapping: dict[str, tuple] = field(default_factory=dict)          # subcategory -> (category, classification)
    silver_record_hashes: dict[str, set] = field(default_factory=dict)  # source_record_id -> {hash, ...}
    owners: dict[str, dict] = field(default_factory=dict)            # owner -> {"accounts": [...], "cards": [...]}


def _card_patterns(owners: dict) -> dict[str, list[tuple[str, re.Pattern]]]:
    """account -> [(other_owner, card regex)] for every card NOT belonging to that account's owner."""
    out: dict[str, list] = {}
    for owner, cfg in owners.items():
        others = [
            (o, re.compile(rf"\*{re.escape(str(card))}(?!\d)"))
            for o, ocfg in owners.items() if o != owner
            for card in (ocfg or {}).get("cards", []) or []
        ]
        for acc in (cfg or {}).get("accounts", []) or []:
            out[acc] = others
    return out


def _amount_col(df: pd.DataFrame) -> str:
    return "amount_eur" if "amount_eur" in df.columns else "amount"


def _unpaired_transfers(df: pd.DataFrame) -> pd.Series:
    """True for Transfer rows with no opposite-sign, same-amount Transfer on another account within the window."""
    amt = _amount_col(df)
    is_tr = df["subcategory"].isin(TRANSFER_SUBCATS)
    tr = df.loc[is_tr, ["transaction_date", "account_name", amt]].copy()
    tr["transaction_date"] = pd.to_datetime(tr["transaction_date"])
    tr["cents"] = (pd.to_numeric(tr[amt]) * 100).round().astype("int64")
    result = pd.Series(False, index=df.index)
    for idx, row in tr.iterrows():
        cand = tr[
            (tr["cents"] == -row["cents"])
            & (tr["account_name"] != row["account_name"])
            & ((tr["transaction_date"] - row["transaction_date"]).abs().dt.days <= PAIR_WINDOW_DAYS)
        ]
        result.at[idx] = cand.empty
    return result


def derive_flags(df: pd.DataFrame, ctx: ReviewContext) -> pd.DataFrame:
    """Return a copy of df with flag_list, flags, severity and fix_hint columns.

    Expects silver-shaped columns: transaction_hash, transaction_date,
    transaction_type, amount (or amount_eur), subcategory, account_name,
    description, and optionally source_record_id.
    """
    out = df.copy()
    if out.empty:
        for c in ("flag_list", "flags", "severity", "fix_hint"):
            out[c] = pd.Series(dtype=object)
        return out

    desc = out.get("description", pd.Series("", index=out.index)).fillna("").astype(str)
    sub = out["subcategory"]
    cat = sub.map(lambda s: ctx.mapping.get(s, (None, None))[0])
    is_income = out["transaction_type"].eq("INCOME")
    acc = out["account_name"].fillna("").astype(str)

    masks: dict[str, pd.Series] = {}
    masks["UNMAPPED_SUBCAT"] = ~sub.isin(list(ctx.mapping))
    masks["INCOME_UNMAPPED_REAL"] = is_income & cat.isna()
    masks["HASH_COLLISION_IN_BATCH"] = out["transaction_hash"].duplicated(keep=False)

    if "source_record_id" in out.columns and ctx.silver_record_hashes:
        rid = out["source_record_id"]
        masks["RECORD_ALREADY_IN_SILVER"] = pd.Series(
            [
                pd.notna(r) and r in ctx.silver_record_hashes and h not in ctx.silver_record_hashes[r]
                for r, h in zip(rid, out["transaction_hash"])
            ],
            index=out.index,
        )

    if ctx.owners:
        pats = _card_patterns(ctx.owners)
        masks["CROSS_OWNER_CARD"] = pd.Series(
            [any(p.search(d) for _, p in pats.get(a, [])) for a, d in zip(acc, desc)],
            index=out.index,
        )

    masks["INTERNAL_MOVE_AS_INCOME"] = is_income & cat.eq("Income") & desc.str.contains(INTERNAL_MOVE_RE)
    masks["TOPUP_AS_SAVINGS"] = (
        sub.eq("Savings") & desc.str.contains(TOPUP_TO_REVOLUT_RE) & ~acc.str.contains("Revolut", case=False)
    )

    # Same account + same reference + same amount. A bank fee shares the reference of the
    # payment it belongs to but has its own amount, so it does not count as a duplicate.
    ref = desc.str.extract(BANK_REF_RE)[0]
    amt_cents = (pd.to_numeric(out[_amount_col(out)]) * 100).round()
    masks["SAME_BANK_REF"] = ref.notna() & pd.DataFrame({"a": acc, "r": ref, "c": amt_cents}).duplicated(keep=False)

    masks["TRANSFER_UNPAIRED"] = _unpaired_transfers(out)
    masks["TRANSFER"] = sub.isin(TRANSFER_SUBCATS)
    masks["INCOME_NON_INCOME_REFUND"] = is_income & cat.notna() & cat.ne("Income")
    masks["ALIMENTS_INCOME"] = is_income & sub.isin(ALIMENTS_SUBCATS)

    flag_lists = [[] for _ in range(len(out))]
    for flag in FLAGS:  # FLAGS order -> stable flag order per row
        m = masks.get(flag)
        if m is None:
            continue
        for i, hit in enumerate(m.fillna(False).to_numpy()):
            if hit:
                flag_lists[i].append(flag)

    out["flag_list"] = flag_lists
    out["flags"] = [",".join(f) for f in flag_lists]
    out["severity"] = [
        ERROR if any(f in ERROR_FLAGS for f in fl) else (REVIEW if fl else "") for fl in flag_lists
    ]
    out["fix_hint"] = ["; ".join(FLAGS[f][1] for f in fl if FLAGS[f][1]) for fl in flag_lists]
    return out


# --------------------------------------------------------------------------- #
# Source field drift (spec 010)
# --------------------------------------------------------------------------- #
# Row flags check values; this checks whole fields. When BudgetBakers stops
# sending a field (payee went empty in 2026-06 and nobody noticed for six
# months), its fill rate in the batch drops far below its recent history.
DRIFT_FIELDS = (
    "description", "payee", "payment_method", "account_name",
    "currency", "category_id", "source_record_id",
)
# Fields the app is known to have stopped sending: reported, not flagged.
ACCEPTED_EMPTY = {
    "payee": "BudgetBakers API stopped sending it in 2026-06",
    "payment_method": "BudgetBakers API stopped sending it in 2026-07",
}
MIN_DRIFT_ROWS = 20      # smaller batches are too noisy to judge
MIN_BASELINE_FILL = 0.2  # a field rarely filled before can't "empty out"


def fill_rate(series: pd.Series) -> float:
    """Share of values that are neither null nor blank."""
    if series.empty:
        return 0.0
    return float((series.notna() & series.astype(str).str.strip().ne("")).mean())


def emptied_fields(batch: pd.DataFrame, baseline: dict[str, float]) -> list[tuple[str, float, float]]:
    """Fields filled in recent silver but in under half as many batch rows.

    `baseline` maps field -> fill rate in recent silver. Returns
    (field, baseline rate, batch rate) for each emptied field.
    """
    if len(batch) < MIN_DRIFT_ROWS:
        return []
    out = []
    for col, before in baseline.items():
        if col in ACCEPTED_EMPTY or col not in batch.columns or before < MIN_BASELINE_FILL:
            continue
        now = fill_rate(batch[col])
        if now < before / 2:
            out.append((col, before, now))
    return out
