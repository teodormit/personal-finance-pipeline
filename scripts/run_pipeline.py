"""
Unified Pipeline Entry Point
============================

Single command to run full or incremental expense pipeline.
Supports API extraction (BudgetBakers) and file-based extraction.

Usage:
  python scripts/run_pipeline.py --mode incremental
  python scripts/run_pipeline.py --mode full --source api
  python scripts/run_pipeline.py --mode full --source file --file data/raw/export.xlsx

Gold-only full refresh (skips extract/silver, recomputes gold):
  python scripts/run_pipeline.py --refresh-gold notability
  python scripts/run_pipeline.py --refresh-gold save-potential
  python scripts/run_pipeline.py --refresh-gold both --window-days 365
"""

import argparse
import shutil
import subprocess
import sys
from pathlib import Path

# Add src to path
_project_root = Path(__file__).resolve().parent.parent
_src_path = _project_root / "src"
if str(_src_path) not in sys.path:
    sys.path.insert(0, str(_src_path))


def _backup_after_load() -> None:
    """Back up the warehouse after a successful load (spec 011).

    The data only changes when we load, so this is when a backup is due.
    scripts/backup.ps1 dumps, copies to Google Drive and prunes old dumps.
    A failure does not undo the load, but it must not be silent.
    """
    script = Path(__file__).resolve().parent / "backup.ps1"
    if sys.platform != "win32" or shutil.which("powershell") is None:
        print("\n[BACKUP] Skipped: backup.ps1 needs Windows PowerShell on the host. "
              "Run it by hand after this load.")
        return
    print("\n[BACKUP] Backing up the warehouse...", flush=True)
    result = subprocess.run(
        ["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(script)]
    )
    if result.returncode != 0:
        print("\n" + "!" * 70)
        print("[BACKUP] FAILED: the load is committed but NOT backed up.")
        print("         Fix the cause, then run: powershell -File scripts/backup.ps1")
        print("!" * 70)


def _refresh_prices_after_load() -> None:
    """Refresh official prices and print the 12-month result (spec 012).

    Runs as its own process with a time limit, so a slow or broken Eurostat can
    never hold up or undo a load. Old prices stay until the next refresh.
    """
    script = Path(__file__).resolve().parent / "refresh_prices.py"
    print("\n[PRICES] Refreshing official prices...", flush=True)
    try:
        ok = subprocess.run([sys.executable, str(script)], timeout=120).returncode == 0
    except subprocess.TimeoutExpired:
        ok = False
    if not ok:
        print("[PRICES] Not refreshed; the load is fine. "
              "Try again any time: python scripts/refresh_prices.py")


def _preflight_db_check():
    """Verify DB connection and required schemas exist. Fail fast if not."""
    from utils.db_connector import get_db_connector

    try:
        db = get_db_connector()
        with db.connect() as conn:
            cursor = conn.cursor()
            cursor.execute("""
                SELECT schema_name FROM information_schema.schemata
                WHERE schema_name IN ('staging', 'bronze', 'silver', 'metadata', 'gold')
            """)
            found = {row[0] for row in cursor.fetchall()}
        required = {"staging", "bronze", "silver", "metadata", "gold"}
        missing = required - found
        if missing:
            raise RuntimeError(
                f"Database missing required schemas: {sorted(missing)}. "
                f"Found: {sorted(found)}. Run init scripts first."
            )
    except Exception as e:
        print(f"Pre-flight check failed: {e}")
        raise


def main():
    from loaders.incremental_load import PRESET_CHOICES

    parser = argparse.ArgumentParser(
        description="Run personal finance expense pipeline",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python scripts/run_pipeline.py --mode incremental
  python scripts/run_pipeline.py --mode incremental --account-filter bgn_final --source file --file data/raw/export.xlsx
  python scripts/run_pipeline.py --mode full --source api
  python scripts/run_pipeline.py --mode full --source file --file data/raw/export.xlsx
        """,
    )
    parser.add_argument(
        "--mode",
        choices=["full", "incremental"],
        default="incremental",
        help="Full load (truncate silver) or incremental (append only)",
    )
    parser.add_argument(
        "--source",
        choices=["api", "file"],
        default="api",
        help="Extract from BudgetBakers API or local file",
    )
    parser.add_argument(
        "--file",
        help="Path to source file (required when --source=file)",
    )
    parser.add_argument(
        "--from-date",
        help="Start date for API extraction (YYYY-MM-DD). Override: full=1yr ago, incremental=day after last silver",
    )
    parser.add_argument(
        "--to-date",
        help="End date for API extraction (YYYY-MM-DD). Override: default=today",
    )
    parser.add_argument(
        "--account-filter",
        choices=PRESET_CHOICES,
        default="eur",
        help="Account filter preset for incremental mode (default: eur). Presets are defined in config/accounts.yaml.",
    )
    parser.add_argument(
        "--refresh-gold",
        choices=["notability", "save-potential", "both"],
        help="Skip extract/silver and only do a full rebuild of the chosen gold table(s)",
    )
    parser.add_argument(
        "--window-days",
        type=int,
        default=365,
        help="Lookback window in days for gold refresh (default: 365)",
    )
    args = parser.parse_args()

    if args.source == "file" and not args.file:
        parser.error("--file is required when --source=file")

    # Pre-flight: verify DB connection and required schemas exist
    _preflight_db_check()

    # Gold-only refresh path: skip extract / silver entirely.
    if args.refresh_gold:
        from utils.db_connector import get_db_connector

        db = get_db_connector()
        targets = (
            ["notability", "save-potential"]
            if args.refresh_gold == "both"
            else [args.refresh_gold]
        )
        for target in targets:
            if target == "notability":
                from loaders.gold_notable_loader import refresh_notability_for_hashes

                n = refresh_notability_for_hashes(
                    db, hashes=None, full=True, window_days=args.window_days
                )
                print(f"\n[GOLD] Refreshed {n:,} rows in gold.transaction_notability")
            else:
                from loaders.gold_save_potential_loader import (
                    refresh_save_potential_for_hashes,
                )

                n = refresh_save_potential_for_hashes(
                    db, hashes=None, full=True, window_days=args.window_days
                )
                print(
                    f"\n[GOLD] Refreshed {n:,} rows in gold.transaction_save_potential"
                )
        sys.exit(0)

    if args.mode == "full":
        if args.source == "file":
            from loaders.initial_load import InitialDataLoader

            loader = InitialDataLoader(file_path=args.file)
            success = loader.load()
        else:
            # Full load from API: extract date range, save to temp file, run initial load
            from datetime import datetime, timedelta
            import uuid

            from extractors.budgetbakers_extractor import BudgetBakersExtractor
            from loaders.initial_load import InitialDataLoader

            date_to = datetime.now()
            date_from = date_to - timedelta(days=365)
            if args.from_date:
                date_from = datetime.strptime(args.from_date, "%Y-%m-%d")
            if args.to_date:
                date_to = datetime.strptime(args.to_date, "%Y-%m-%d")

            extractor = BudgetBakersExtractor()
            df = extractor.extract(date_from=date_from, date_to=date_to)
            if len(df) == 0:
                print("No data extracted from API.")
                sys.exit(0)

            tmp_dir = _project_root / "data" / "processed"
            tmp_dir.mkdir(parents=True, exist_ok=True)
            tmp_file = tmp_dir / f"api_extract_{uuid.uuid4().hex[:8]}.csv"
            df.to_csv(tmp_file, index=False)
            try:
                loader = InitialDataLoader(file_path=str(tmp_file))
                success = loader.load()
            finally:
                tmp_file.unlink(missing_ok=True)
    else:
        from loaders.incremental_load import IncrementalDataLoader

        loader = IncrementalDataLoader(
            source=args.source,
            file_path=args.file,
            account_filter=args.account_filter,
            from_date=args.from_date,
            to_date=args.to_date,
        )
        success = loader.load()

    if success:
        _refresh_prices_after_load()
        _backup_after_load()
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()
