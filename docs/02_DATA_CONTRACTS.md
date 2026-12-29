# Data Contracts

## Record Identity (spec 008, 2026-12)
Three columns, three jobs:

| Column | What it is | Changes when |
|---|---|---|
| `transaction_id` | The warehouse's own key (`BIGSERIAL`). A silver row keeps it for life. | Never (only a full rebuild renumbers rows) |
| `source_record_id` | The app's record id (API loads; `NULL` for file imports). Recognises a record loaded before. At most one silver row per id (unique index, migration 011). | The app reissues ids (not expected) |
| `transaction_hash` | SHA-256 of date + amount + subcategory + note. A content fingerprint: detects edits, and is the only match for rows without an app id. | The record is edited, or its subcategory label changes |

How an incremental load treats each incoming row:
- Hash already in silver → unchanged, skipped.
- App id in silver, hash not → edited in the app: its silver row is **updated in place** (same `transaction_id`); the old values go to `metadata.transaction_audit`.
- Neither → new, inserted.

If the app ever stops sending ids, loads fall back to hash-only matching (the pre-2026-12 behaviour) with no code change. Gold is rebuilt from silver on every load and joins on `transaction_hash`, so it follows edits automatically.

## Subcategory Names (spec 009, 2026-12)
The warehouse owns its subcategory names; BudgetBakers' spellings are translated on the way in. In May 2026 BudgetBakers replaced its category set, changing names **and** `category_id`s, so no source value is a stable key for a subcategory.

- `ExpenseTransformer.SUBCATEGORY_ALIASES` maps each app spelling to the warehouse name, for every transaction type, **before the hash is built**. A rename in the app therefore changes neither the hash nor the history gold scores against.
- Rule for the warehouse name: keep the spelling silver already holds; if it holds both, the older one (it carries the file-imported rows, which have no app id).
- `silver.subcategory` can differ from what the app shows today (e.g. warehouse `Bar, cafe`, app `Bar cafe`). `category_id` is kept as delivered and is not a grouping key.
- `silver.category_mapping` is keyed by the warehouse name. Its rows for app spellings (migrations 004/005/008/010) are no longer hit by new loads.

## Official Prices and the 12-Month Comparison (spec 012, 2026-12)
One question: what would last year's spending cost at today's prices, and is the rest of the change prices or my own choices?

**The formula, per month and subcategory**
- Spending = expenses minus refunds (`income_type = 'REFUND'` in the same subcategory).
- Last year at today's prices = last year's spending × price index now ÷ price index a year ago.
- `my_prices` = that amount − last year. `my_choices` = this year − that amount: more, better or different, which the data can't tell apart.
- `last_year + my_prices + my_choices = this_year`, always. My inflation at any level = `SUM(my_prices) / SUM(last_year)`.

| Object | One row per | Rule |
|---|---|---|
| `silver.price_index` | COICOP code and month | Eurostat HICP for Bulgaria, latest release only. Replaced whole, never patched, because a new base year changes every value. |
| `silver.account_owner` | account | Filled from `owners` in `config/accounts.yaml`; rows are added and updated, never deleted. |
| `silver.category_mapping.coicop_code` | subcategory | A price code, `TOTAL` (overall inflation), `EXCLUDED` (left out on purpose) or `NULL` (undecided). |
| `gold.spending_vs_last_year` | owner, month, subcategory | Every euro column can be summed. Single months are noisy. |
| `gold.spending_12_months` | owner, month, subcategory | The 12 months ending in `month`. Read and chart this one. |
| `gold.pay_vs_prices` | owner, month | Wage growth against my own inflation, as fractions. |

**When a month appears:** every followed price code has reached it, and the owner's data holds its last day or later. A missing price holds the result back instead of lowering it.

**`comparable`:** false when any part of the comparison is older than the owner's `comparable_from`. Prices are still valid there; `my_choices` is not.

**Left out on purpose:** money that isn't everyday consumption, such as loans, support, taxes, transfers, savings and investments. The full list is every subcategory marked `EXCLUDED`.

## Core Expectations by Layer

### Staging
- Temporary shape for ingestion and quick validation.
- Can be truncated and rebuilt each run.

### Bronze (`bronze.transactions_raw`)
- Append-only immutable raw archive.
- Keeps ingestion metadata (`ingestion_batch_id`, timestamps, source markers).

### Silver (`silver.transactions`)
- One analytical row per record: unique `transaction_hash`, and unique `source_record_id` where present.
- Required analytical fields include:
  - `transaction_date`
  - `transaction_type`
  - `amount_abs_eur`
  - `subcategory`
  - `year_month`
  - `classification` (enriched via category mapping)

### Gold Notability (`gold.transaction_notability`)
Required conceptual fields:
- Key + context: `transaction_hash`, `transaction_date`, `subcategory`, `amount_abs_eur`
- Historical stats: `hist_window_days`, `hist_n_txns`, `hist_avg_amount_eur`, `hist_std_amount_eur`, `hist_max_amount_eur`
- Score outputs: `amount_z_score`, `notability_score`, `notability_label`, `notability_reason`

### Gold Save Potential (`gold.transaction_save_potential`)
Required conceptual fields:
- Key + context: `transaction_hash`, `transaction_date`, `subcategory`, `classification`, `amount_abs_eur`
- Components: `avoidability`, `month_txn_count`, `hist_avg_monthly_count`, `freq_ratio`, `freq_excess`, `amount_z_score`, `amt_excess`
- Score outputs: `save_potential_score`, `save_potential_label`, `save_potential_reason`

## Temporal Window Contract
- Both models default to a 365-day lookback (`window_days=365`).
- Incremental loaders fetch a widened silver slice from `min(target_date)-365` through `max(target_date)` for relevant subcategories.

## Classification Contract
- Source of truth: `silver.category_mapping` joined in loaders.
- Expected values: `WANT`, `NEED`, `MUST`.
- Save-potential fallback for missing/unmapped classification defaults to NEED behavior.

## Idempotency Contract
- Incremental silver load inserts unknown records and updates edited ones (see Record Identity); re-running a window changes nothing.
- Gold loaders use UPSERT on `transaction_hash`.
