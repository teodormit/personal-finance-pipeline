"""
Incremental Data Load Script
Loads new transactions without truncating silver, and updates records that
were edited in the app since they were loaded (see `_load_silver`).
"""

import argparse
import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional

import pandas as pd
from psycopg2.extras import execute_batch

_src_root = Path(__file__).resolve().parent.parent
if str(_src_root) not in sys.path:
    sys.path.insert(0, str(_src_root))

from extractors.budgetbakers_extractor import BudgetBakersExtractor
from loaders.base_loader import BaseLoader
from utils.config import load_account_presets

# Account-filter presets: allowed accounts + optional per-account end dates
# (YYYY-MM-DD inclusive). Real account names are personal data, so they live in
# gitignored config/accounts.yaml (template: config/accounts.example.yaml) and
# are loaded here at import time. The module-level name is kept so the inspect
# script and argparse (PRESET_CHOICES) can import it unchanged.
ACCOUNT_FILTER_PRESETS = load_account_presets()
PRESET_CHOICES = sorted(ACCOUNT_FILTER_PRESETS)


class IncrementalDataLoader(BaseLoader):
    """Inserts new records into silver and updates records edited in the app."""

    header_text = "PERSONAL FINANCE PIPELINE - INCREMENTAL LOAD"
    summary_text = "INCREMENTAL LOAD COMPLETE"
    created_by = "incremental_load_script"

    def __init__(
        self,
        source: str = "api",
        file_path: str = None,
        account_filter: Optional[str] = "eur",
        from_date: Optional[str] = None,
        to_date: Optional[str] = None,
    ):
        """
        Args:
            source: 'api' for BudgetBakers API, 'file' for local file
            file_path: Path to source file (required when source='file')
            account_filter: 'eur' (default) or 'bgn_final'. 'all' = no filter.
            from_date: Override start date for API extraction (YYYY-MM-DD). Default: day after last silver.
            to_date: Override end date for API extraction (YYYY-MM-DD). Default: today.
        """
        self.source = source
        self.file_path = Path(file_path) if file_path else None
        self.account_filter = account_filter
        self.from_date = from_date
        self.to_date = to_date

        source_file_name = (
            "budgetbakers_api"
            if source == "api"
            else (self.file_path.name if self.file_path else "unknown")
        )
        super().__init__(source_file_name=source_file_name)

    # ------------------------------------------------------------------ #
    # Extract
    # ------------------------------------------------------------------ #
    def _extract(self) -> pd.DataFrame:
        if self.source == "api":
            return self._extract_from_api()
        if not self.file_path:
            raise FileNotFoundError("file_path is required when source='file'")
        return self._extract_from_file(self.file_path)

    def _extract_from_api(self) -> pd.DataFrame:
        """Pull from BudgetBakers API. Watermark = max(silver.transaction_date) + 1d."""
        last_date = self._get_last_silver_date()
        date_to = (
            datetime.strptime(self.to_date, "%Y-%m-%d")
            if self.to_date
            else datetime.now()
        )
        date_from = (
            datetime.strptime(self.from_date, "%Y-%m-%d")
            if self.from_date
            else (
                (last_date + timedelta(days=1))
                if last_date
                else (date_to - timedelta(days=365))
            )
        )
        if date_from >= date_to:
            print("\n[EXTRACT] No new date range - silver is up to date.")
            return pd.DataFrame()

        df = BudgetBakersExtractor().extract(date_from=date_from, date_to=date_to)
        self.run_stats["rows_extracted"] = len(df)
        return df

    def _get_last_silver_date(self) -> Optional[datetime]:
        with self.db.connect() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT MAX(transaction_date) FROM silver.transactions")
            row = cursor.fetchone()
            val = row[0] if row else None
            if val is None:
                return None
            if isinstance(val, datetime):
                return val
            return datetime.combine(val, datetime.min.time())

    # ------------------------------------------------------------------ #
    # Post-transform: account filter
    # ------------------------------------------------------------------ #
    def _post_transform(self, df: pd.DataFrame) -> pd.DataFrame:
        return apply_account_filter(df, self.account_filter)

    # ------------------------------------------------------------------ #
    # Silver load: insert new records, update edited ones (spec 008)
    # ------------------------------------------------------------------ #
    # Record identity — three columns, three jobs:
    #   transaction_id    the warehouse's own key; a row keeps it for life.
    #   source_record_id  the app's id; recognises a record we loaded before.
    #   transaction_hash  a fingerprint of the content (date, amount,
    #                     subcategory, note); it changes when the record is
    #                     edited, and is the only match for rows without an
    #                     app id (file imports, or if the app drops its ids).
    # Each incoming row is one of:
    #   hash already in silver               -> unchanged, skip
    #   app id in silver, hash is not        -> edited in the app, update that row
    #   neither                              -> new, insert
    def _load_silver(self, df: pd.DataFrame, conn) -> None:
        print("\n[LOAD SILVER] Loading records into silver.transactions...")

        cursor = conn.cursor()
        cursor.execute("SELECT transaction_hash, source_record_id FROM silver.transactions")
        silver_keys = cursor.fetchall()
        existing_hashes = {h for h, _ in silver_keys}
        existing_records = {rid for _, rid in silver_keys if rid is not None}

        record_ids = df.get("source_record_id", pd.Series(None, index=df.index, dtype=object))
        unchanged = df["transaction_hash"].isin(existing_hashes)
        edited = ~unchanged & record_ids.isin(existing_records)
        new_df = df[~unchanged & ~edited].copy()

        self.run_stats["rows_skipped_duplicates"] = int(unchanged.sum())
        updated = self._update_edited_records(df[edited], conn)

        if len(new_df) == 0:
            print(f"  No new records ({updated:,} updated, {int(unchanged.sum()):,} unchanged).")
            self.run_stats["rows_loaded_silver"] = 0
            self._new_expense_hashes = set()
            return

        # Track new EXPENSE hashes for targeted gold refresh after commit.
        expense_mask = (
            new_df["transaction_type"].astype(str).str.upper() == "EXPENSE"
        )
        self._new_expense_hashes = set(
            new_df.loc[expense_mask, "transaction_hash"].astype(str)
        )

        silver_df = self._prepare_silver_df(new_df)
        rows = self._bulk_insert(silver_df, "silver", "transactions", conn)
        self.run_stats["rows_loaded_silver"] = rows
        print(
            f"  Inserted {rows:,} new rows, updated {updated:,} edited, "
            f"skipped {int(unchanged.sum()):,} unchanged"
        )

    def _update_edited_records(self, edited_df: pd.DataFrame, conn) -> int:
        """Overwrite each edited record's silver row with its current version. Added in spec 008 27.12.2026.

        The row keeps its transaction_id. Pipeline writes normally skip the
        audit log, but an edit is a correction worth keeping, so the log is
        switched on for these UPDATEs: the old values land in
        metadata.transaction_audit. category, classification and income_type
        are cleared here and refilled from the new subcategory by
        _update_category_mapping, later in the same transaction.
        """
        if edited_df.empty:
            return 0

        silver_df = self._prepare_silver_df(edited_df).drop(
            columns=["created_at", "created_by", "source_raw_id", "classification"],
            errors="ignore",
        )
        columns = [c for c in silver_df.columns if c != "source_record_id"]
        set_clause = ", ".join(f'"{c}" = %s' for c in columns)
        query = (
            f"UPDATE silver.transactions SET {set_clause}, "
            "category = NULL, classification = NULL, income_type = NULL "
            "WHERE source_record_id = %s"
        )
        values = silver_df[columns + ["source_record_id"]].values.tolist()

        cursor = conn.cursor()
        cursor.execute(
            "SELECT set_config('audit.suppress', 'off', true), "
            "set_config('audit.actor', %s, true), "
            "set_config('audit.reason', 'edited in the app; reloaded', true)",
            (self.created_by,),
        )
        execute_batch(cursor, query, values, page_size=1000)
        cursor.execute("SELECT set_config('audit.suppress', 'on', true)")
        return len(values)

    # ------------------------------------------------------------------ #
    # Gold refresh: always a full rebuild (spec 002)
    # ------------------------------------------------------------------ #
    # A targeted refresh of only the new hashes left neighbours stale (same
    # month's frequency counts, later rows' rolling baselines). At this data
    # volume a full rebuild takes seconds, so correctness wins.
    # `_new_expense_hashes` is still tracked in `_load_silver` but no longer
    # drives gold.
    def _refresh_gold_notability(self):
        super()._refresh_gold_notability(full=True)

    def _refresh_gold_save_potential(self):
        super()._refresh_gold_save_potential(full=True)


def apply_account_filter(
    df: pd.DataFrame, account_filter: Optional[str]
) -> pd.DataFrame:
    """Filter DataFrame by account preset. Shared by loader and inspect script."""
    if account_filter in (None, "all"):
        return df

    preset = ACCOUNT_FILTER_PRESETS.get(account_filter)
    if preset is None:
        print(
            f"\n[ACCOUNT FILTER] Unknown preset '{account_filter}', skipping filter."
        )
        return df

    allowed = set(preset["allowed_accounts"])
    end_dates = preset.get("account_end_dates", {})

    if "account" not in df.columns or "date" not in df.columns:
        print(
            "\n[ACCOUNT FILTER] Missing 'account' or 'date' column, skipping filter."
        )
        return df

    dates = pd.to_datetime(df["date"], errors="coerce")
    mask_allowed = df["account"].astype(str).str.strip().isin(allowed)

    mask_date_ok = pd.Series(True, index=df.index)
    for acc, end_str in end_dates.items():
        end_ts = pd.Timestamp(end_str)
        acc_mask = df["account"].astype(str).str.strip() == acc
        mask_date_ok = mask_date_ok & (~acc_mask | (dates <= end_ts))

    mask = mask_allowed & mask_date_ok
    filtered = df[mask].copy()
    dropped = len(df) - len(filtered)

    unrecognized = df.loc[
        ~df["account"].astype(str).str.strip().isin(allowed), "account"
    ].astype(str).str.strip().value_counts()
    if not unrecognized.empty:
        print(f"\n[ACCOUNT FILTER] WARNING: rows from accounts not in preset '{account_filter}':")
        for acc_name, count in unrecognized.items():
            print(f"    - '{acc_name}': {count:,} rows")

    print(
        f"\n[ACCOUNT FILTER] Preset '{account_filter}': "
        f"kept {len(filtered):,} of {len(df):,} rows (dropped {dropped:,})"
    )
    return filtered


def main():
    parser = argparse.ArgumentParser(description="Incremental load of expense data")
    parser.add_argument(
        "--source",
        choices=["api", "file"],
        default="api",
        help="Extract from API or file",
    )
    parser.add_argument(
        "--file", help="Path to source file (required when --source=file)"
    )
    parser.add_argument(
        "--account-filter",
        choices=PRESET_CHOICES,
        default="eur",
        help="Account filter preset (default: eur). Presets are defined in config/accounts.yaml.",
    )
    parser.add_argument(
        "--from-date",
        help="Start date for API extraction (YYYY-MM-DD). Default: day after last silver",
    )
    parser.add_argument(
        "--to-date",
        help="End date for API extraction (YYYY-MM-DD). Default: today",
    )
    args = parser.parse_args()

    if args.source == "file" and not args.file:
        parser.error("--file is required when --source=file")

    loader = IncrementalDataLoader(
        source=args.source,
        file_path=args.file,
        account_filter=args.account_filter,
        from_date=args.from_date,
        to_date=args.to_date,
    )
    success = loader.load()
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()
