# Runbook

## Prerequisites
- PostgreSQL running (Docker compose stack up)
- `.env` configured (DB settings, API token)
- Python environment with dependencies installed
- Gold DDL scripts executed once:
  - `SQLs/create_gold_transaction_notability.sql`
  - `SQLs/create_gold_transaction_save_potential.sql`

## Standard Commands

### 1) Normal incremental (most common)
```bash
python scripts/run_pipeline.py --mode incremental
```
Behavior:
- API source by default
- Uses silver watermark (`MAX(transaction_date)+1` to now)
- Inserts only new silver hashes
- Refreshes both gold tables for new expense hashes

### 2) Incremental with explicit date range
```bash
python scripts/run_pipeline.py --mode incremental --from-date 2026-04-01 --to-date 2026-04-10
```

### 3) Incremental from file
```bash
python scripts/run_pipeline.py --mode incremental --source file --file data/raw/export.xlsx
```

### 4) Full rebuild from file
```bash
python scripts/run_pipeline.py --mode full --source file --file data/raw/full_export.xlsx
```

### 5) Full rebuild from API
```bash
python scripts/run_pipeline.py --mode full --source api --from-date 2024-01-01 --to-date 2026-04-01
```

### 6) Manual gold full refresh (repair/recompute)
```bash
python scripts/run_pipeline.py --refresh-gold notability
python scripts/run_pipeline.py --refresh-gold save-potential
python scripts/run_pipeline.py --refresh-gold both
```

## Records Edited in the App After Loading
Load the window that holds the edited records again. A record whose app id is already in silver updates its row in place; unchanged rows are skipped and gold is rebuilt (see `docs/02_DATA_CONTRACTS.md`, Record Identity).

1. Dry run: the `RECORD_ALREADY_IN_SILVER` rows in the review CSV are the records that will update.
   ```bash
   python scripts/inspect_incremental_load.py --from-date 2026-11-01 --to-date 2026-12-01 --account-filter combined --save
   ```
2. Load the same window.
   ```bash
   python scripts/run_pipeline.py --mode incremental --from-date 2026-11-01 --to-date 2026-12-01 --account-filter combined
   ```

The old values are in `metadata.transaction_audit` (`changed_by = 'incremental_load_script'`). Rows loaded from files before 2025-08 have no app id, so an edit to one of them still loads as a second row; fix those by hand.

## When BudgetBakers Renames a Category
The dry run flags the new spelling as `UNMAPPED_SUBCAT` (ERROR).

1. Add one line to `SUBCATEGORY_ALIASES` in `src/transformers/expense_transformer.py`: `'<new app spelling>': '<warehouse name>'`.
2. Dry run again: the flag is gone; rows loaded earlier under the new spelling show as `RECORD_ALREADY_IN_SILVER`.
3. Load the window that holds them. They are relabelled in place (audited) and gold is rebuilt.

A rename that only changes letter case (e.g. `Charges, fees`) hashes the same, so step 3 skips those rows: relabel them with a one-line audited migration (see migration 012).
A genuinely new subcategory is not an alias: add it to `silver.category_mapping` with a migration instead.

## When the Dry Run Reports FIELD_EMPTIED
The dry run compares how often each source field (note, payee, account, currency, app ids, ...) is filled in the incoming batch with the 365 days of silver before it. `FIELD_EMPTIED` means a field dropped to under half its usual fill rate: usually BudgetBakers changed its API.

1. Look at the raw API output: `python scripts/inspect_api_output.py --days 7`. Is the field gone, renamed, or moved?
2. Renamed or moved: map the new name in `src/extractors/api_field_mapper.py`.
3. Gone for good and you accept it: add it to `ACCEPTED_EMPTY` in `src/quality/review_checks.py` with the month it stopped.

The flag is REVIEW: it does not block a `--strict` load.

## Official Prices (spec 012)
Every successful load refreshes Eurostat prices and prints the 12-month result, before the backup. To run it alone:
```bash
python scripts/refresh_prices.py            # safe at any time
python scripts/refresh_prices.py --dry-run  # fetch and check, store nothing
```
If Eurostat is down, the old prices stay and the load is unaffected. New figures normally appear 15-18 days after a month ends; January's come out in late February.

The lines starting with `!` say what to fix:

| Message | What to do |
|---|---|
| `Price code X ends in ...` | Eurostat stopped or delayed that category, and the whole result waits for it. Give those subcategories another code with a small migration. |
| `'X' has no price code` | A new subcategory. Set its `coicop_code` with a small migration, or `EXCLUDED` if it isn't spending. |
| `account(s) have no owner` | Add the account under `owners` in `config/accounts.yaml`, then run the script. **A new bank account goes in two places: `presets` and `owners`.** |
| `Prices are old` | Eurostat may have moved the dataset. Check the URL at the top of the script. A new classification reuses old code numbers for other things, so review the whole match. |

Changing a silver column that the gold views use (`amount_abs_eur`, `subcategory`, `transaction_date`, `account_name`, ...) fails until the views are dropped. Drop and recreate them in the same migration; the SQL is in migration 013 and in the blueprint. `DROP ... CASCADE` on a silver table removes the views without an error.

In Tableau, don't join the three views to each other: Postgres may work one out again for every row of the other. Use one view per data source.

## When to Use Manual Gold Refresh
- Category/classification remapping after historical rows already exist
- Score formula updates
- Backfills/corrections in silver that should reflect in historical gold rows

## Verification Checklist After Run
1. `metadata.pipeline_runs` has SUCCESS entry
2. `silver.transactions` row count increased as expected (incremental)
3. `gold.transaction_notability` updated rows are present
4. `gold.transaction_save_potential` updated rows are present
5. Sample labels/reasons look sensible in Tableau

## Common Pitfalls
- Missing `gold` schema or tables in preflight
- Missing API token for API source
- Classification not populated in silver can reduce save-potential quality
- Small history windows for rare/new subcategories produce sparse stats

---

## Backup & Offsite Copy

### What runs automatically
`scripts/backup.ps1` runs after every successful load (`run_pipeline.py`, host only; spec 011) and weekly from Windows Task Scheduler (Sunday 21:00, only if you are logged on and Docker is running). Each run:
1. `pg_dump` inside the Postgres container → custom-format `.dump` file in `backups/` (one per day; a second run the same day overwrites it)
2. Uploads the dump to Google Drive via rclone (`gdrive:Finance Warehouse Backups/`)
3. Purges local dumps older than 45 days, including manual `*_pre_*` safety dumps

If the post-load backup fails, the load stays committed and `run_pipeline.py` prints a `[BACKUP] FAILED` banner.

### Proving a backup restores
`python scripts/check.py --tier 3` restores the newest dump in `backups/` into a throwaway Postgres and checks it: silver has rows, gold matches silver, no gold orphans, one row per app id, run and migration logs present. It only reads the dump file. A plain `python scripts/check.py` runs it too, after the code tiers.

Run manually at any time:
```powershell
.\scripts\backup.ps1
```

### One-time rclone setup (required before Drive upload works)

**1. Install rclone**
```powershell
winget install Rclone.Rclone
```

**2. Configure a Google Drive remote named `gdrive`**
```powershell
rclone config
```
At the prompts:
- `n` → new remote
- Name: `gdrive`
- Storage type: `drive` (Google Drive)
- `client_id` / `client_secret`: leave blank (uses rclone's built-in OAuth app — no GCP project needed)
- Scope: `1` (full access)
- `root_folder_id`: leave blank
- `service_account_file`: leave blank
- Auto-config: `y` → browser opens for Google account authorization

**3. Create the destination folder in Drive**
Create a folder called `Finance Backups` in your Google Drive root (or adjust `$GdriveFolder` in `backup.ps1`).

**4. Verify**
```powershell
rclone ls gdrive:"Finance Backups"/
```

### Verifying a backup
```powershell
# List local dumps
Get-ChildItem backups\*.dump | Select-Object Name, Length, LastWriteTime

# List Drive copies
rclone ls gdrive:"Finance Backups"/
```

### Restoring from a dump
```powershell
# Copy dump into container and restore
docker cp backups\finance_warehouse_YYYY-MM-DD.dump postgres_container:/tmp/restore.dump
docker exec -e "PGPASSWORD=<password>" postgres_container `
    pg_restore -U $POSTGRES_USER -d finance_warehouse --clean /tmp/restore.dump
```
