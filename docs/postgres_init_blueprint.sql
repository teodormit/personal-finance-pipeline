-- =============================================================================
-- Personal Finance Warehouse - Complete Postgres Schema
-- =============================================================================
-- This single file reconstructs the entire warehouse from scratch: all five
-- schemas (staging -> bronze -> silver -> gold, plus the metadata sidecar),
-- every table and index, and the silver audit trigger. Running it against an
-- empty database yields the exact architecture the pipeline expects.
--
--   Layout:  staging -> bronze -> silver -> gold   (+ metadata sidecar)
--
-- Run it once against a fresh, empty database:
--
--   createdb finance_warehouse
--   psql -d finance_warehouse -f docs/postgres_init_blueprint.sql
--
-- Notes:
--   * This warehouse is modelled against the BudgetBakers (Wallet) data shape:
--     the staging columns mirror the Wallet CSV/XLSX export, and the
--     category_mapping taxonomy below is Wallet's full category/subcategory set.
--   * The owning role defaults to `pipeline_admin` (see the \set just below).
--     Either create that role first, or edit the \set line to your own role.
--   * The category_mapping seed below is the complete classification taxonomy
--     the live warehouse uses - WANT/NEED/MUST per subcategory, NULL for income
--     rows (income carries no avoidability classification).
--   * Owner-specific seed data lives in private scripts/sql/ files that are not
--     part of the public repo; this blueprint is the canonical, sanitized
--     schema of record and is kept in sync with the live warehouse.
-- =============================================================================

\set admin_role pipeline_admin

-- -----------------------------------------------------------------------------
-- 1. Schemas
-- -----------------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS metadata;

COMMENT ON SCHEMA staging  IS 'Transient landing zone; truncated each run';
COMMENT ON SCHEMA bronze   IS 'Immutable raw archive; append-only';
COMMENT ON SCHEMA silver   IS 'Cleaned, deduplicated, enriched analytics base';
COMMENT ON SCHEMA gold     IS 'Transaction-level intelligence (scores, labels)';
COMMENT ON SCHEMA metadata IS 'Pipeline run logs and data quality issues';

-- -----------------------------------------------------------------------------
-- 2. Staging - mirrors source export structure (all TEXT, parsed downstream)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS staging.raw_transactions (
    staging_id        SERIAL PRIMARY KEY,
    date              TEXT,
    note              TEXT,
    type              TEXT,
    payee             TEXT,
    amount            TEXT,
    labels            TEXT,
    account           TEXT,
    category          TEXT,
    currency          TEXT,
    payment           TEXT,
    source_file       VARCHAR(255),
    source_row_number INTEGER,
    loaded_at         TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    batch_id          UUID
);

-- -----------------------------------------------------------------------------
-- 3. Bronze - parsed, validated, never modified
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bronze.transactions_raw (
    raw_id                BIGSERIAL PRIMARY KEY,
    transaction_date      DATE        NOT NULL,
    description           TEXT,
    transaction_type      VARCHAR(50) NOT NULL CHECK (transaction_type IN ('EXPENSE', 'INCOME')),
    payee                 VARCHAR(255),
    amount                NUMERIC(12, 2) NOT NULL,
    labels                VARCHAR(255),
    account_name          VARCHAR(100),
    subcategory           VARCHAR(100) NOT NULL,
    currency              VARCHAR(10)  NOT NULL,
    payment_method        VARCHAR(100),
    source_file           VARCHAR(255) NOT NULL,
    source_row_number     INTEGER,
    ingestion_timestamp   TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
    ingestion_batch_id    UUID         NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_bronze_date     ON bronze.transactions_raw(transaction_date DESC);
CREATE INDEX IF NOT EXISTS idx_bronze_batch_id ON bronze.transactions_raw(ingestion_batch_id);

-- -----------------------------------------------------------------------------
-- 4. Silver - analytics base, deduplicated by transaction_hash
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS silver.category_mapping (
    mapping_id     SERIAL PRIMARY KEY,
    subcategory    VARCHAR(100) NOT NULL UNIQUE,
    category       VARCHAR(100) NOT NULL,
    -- NULL is allowed: income subcategories carry no NEED/WANT/MUST classification.
    classification VARCHAR(20)  DEFAULT 'NEED' CHECK (classification IS NULL OR classification IN ('NEED', 'WANT', 'MUST')),
    created_at     TIMESTAMP    DEFAULT CURRENT_TIMESTAMP,
    updated_at     TIMESTAMP    DEFAULT CURRENT_TIMESTAMP
);

-- Full classification taxonomy, grouped by BudgetBakers (Wallet) category.
-- Income subcategories carry NULL classification (no avoidability meaning).
INSERT INTO silver.category_mapping (subcategory, category, classification) VALUES
    -- Communication, PC
    ('Internet',                    'Communication, PC',    'NEED'),
    ('Phone, cell phone',           'Communication, PC',    'NEED'),
    ('Postal services',             'Communication, PC',    'NEED'),
    ('Software, apps, games',       'Communication, PC',    'WANT'),
    -- Financial expenses
    ('Advisory',                    'Financial expenses',   'MUST'),
    ('Charges, Fees',               'Financial expenses',   'MUST'),
    ('Child Support',               'Financial expenses',   'MUST'),
    ('Fines',                       'Financial expenses',   'MUST'),
    ('Insurances',                  'Financial expenses',   'MUST'),
    ('Loan, interests',             'Financial expenses',   'MUST'),
    ('Taxes',                       'Financial expenses',   'MUST'),
    -- Food & Drinks
    ('Food & Drinks',               'Food & Drinks',        'NEED'),
    ('Groceries',                   'Food & Drinks',        'NEED'),
    ('Bar, cafe',                   'Food & Drinks',        'WANT'),
    ('Restaurants & fast food',     'Food & Drinks',        'WANT'),
    -- Housing
    ('Energy, utilities',           'Housing',              'MUST'),
    ('Maintenance, repairs',        'Housing',              'MUST'),
    ('Mortgage',                    'Housing',              'MUST'),
    ('Property insurance',          'Housing',              'MUST'),
    ('Rent',                        'Housing',              'MUST'),
    ('Services',                    'Housing',              'MUST'),
    -- Income (classification NULL by design)
    ('Aliments',                    'Income',               NULL),
    ('Aliments (Income)',           'Income',               NULL),
    ('Bonus, extra income',         'Income',               NULL),
    ('Checks, coupons',             'Income',               NULL),
    ('Dues & grants',               'Income',               NULL),
    ('Gifts',                       'Income',               NULL),
    ('Income',                      'Income',               NULL),
    ('Interests, dividends',        'Income',               NULL),
    ('Investment income',           'Income',               NULL),
    ('Lending, renting',            'Income',               NULL),
    ('Other income',                'Income',               NULL),
    ('Refunds',                     'Income',               NULL),
    ('Refunds (tax, purchase)',     'Income',               NULL),
    ('Rental income',               'Income',               NULL),
    ('Rental, income',              'Income',               NULL),
    ('Sale',                        'Income',               NULL),
    ('Wage, invoices',              'Income',               NULL),
    -- Investments
    ('Collections',                 'Investments',          'WANT'),
    ('Cryptocurrency',              'Investments',          'WANT'),
    ('Fin. investments',            'Investments',          'WANT'),
    ('Financial investments',       'Investments',          'WANT'),
    ('Investments',                 'Investments',          'WANT'),
    ('Realty',                      'Investments',          'WANT'),
    ('Savings',                     'Investments',          'WANT'),
    ('Stocks, bonds',               'Investments',          'WANT'),
    ('Vehicles, chattels',          'Investments',          'WANT'),
    -- Life & Entertainment
    ('Active sport, fitness',       'Life & Entertainment', 'WANT'),
    ('Alcohol, tobacco',            'Life & Entertainment', 'WANT'),
    ('Books, audio, subscriptions', 'Life & Entertainment', 'WANT'),
    ('Charity, gifts',              'Life & Entertainment', 'WANT'),
    ('Culture, sport events',       'Life & Entertainment', 'WANT'),
    ('Education, development',       'Life & Entertainment', 'WANT'),
    ('Health care, doctor',         'Life & Entertainment', 'WANT'),
    ('Hobbies',                     'Life & Entertainment', 'WANT'),
    ('Holiday, trips, hotels',      'Life & Entertainment', 'WANT'),
    ('Life events',                 'Life & Entertainment', 'WANT'),
    ('Lottery, gambling',           'Life & Entertainment', 'WANT'),
    ('TV, Streaming',               'Life & Entertainment', 'WANT'),
    ('Wellness, beauty',            'Life & Entertainment', 'WANT'),
    -- Other
    ('Other',                       'Other',                'WANT'),
    ('Uncategorized',               'Other',                'WANT'),
    ('Unknown Expense',             'Other',                'WANT'),
    ('UNKNOWNN_CATEGORY',           'Other',                'WANT'),
    -- Shopping
    ('Clothes & shoes',             'Shopping',             'WANT'),
    ('Drug-store, chemist',         'Shopping',             'WANT'),
    ('Electronics, accessories',    'Shopping',             'WANT'),
    ('Free time',                   'Shopping',             'WANT'),
    ('Gifts, joy',                  'Shopping',             'WANT'),
    ('Health and beauty',           'Shopping',             'WANT'),
    ('Home, garden',                'Shopping',             'WANT'),
    ('Jewels, accessories',         'Shopping',             'WANT'),
    ('Kids',                        'Shopping',             'WANT'),
    ('Pets, animals',               'Shopping',             'WANT'),
    ('Stationary, tools',           'Shopping',             'WANT'),
    -- Transfers
    ('Transfer',                    'Transfers',            'WANT'),
    ('Transfer, withdraw',          'Transfers',            'WANT'),
    -- Transportation
    ('Business trips',              'Transportation',       'NEED'),
    ('Long distance',               'Transportation',       'NEED'),
    ('Public transport',            'Transportation',       'NEED'),
    ('Taxi',                        'Transportation',       'NEED'),
    ('Transportation',              'Transportation',       'NEED'),
    -- Vehicle
    ('Fuel',                        'Vehicle',              'NEED'),
    ('Leasing',                     'Vehicle',              'NEED'),
    ('Parking',                     'Vehicle',              'NEED'),
    ('Rentals',                     'Vehicle',              'NEED'),
    ('Vehicle',                     'Vehicle',              'NEED'),
    ('Vehicle insurance',           'Vehicle',              'NEED'),
    ('Vehicle maintenance',         'Vehicle',              'NEED')
ON CONFLICT (subcategory) DO NOTHING;

CREATE TABLE IF NOT EXISTS silver.transactions (
    transaction_id       BIGSERIAL PRIMARY KEY,                  -- warehouse key; a row keeps it for life (spec 008)
    transaction_hash     VARCHAR(64) UNIQUE NOT NULL,            -- SHA-256(date|amount|subcategory|description); changes when the record is edited
    transaction_date     DATE        NOT NULL,
    transaction_type     VARCHAR(50) NOT NULL CHECK (transaction_type IN ('EXPENSE', 'INCOME')),

    -- Original currency
    amount               NUMERIC(12, 2) NOT NULL,
    amount_abs           NUMERIC(12, 2) NOT NULL,
    currency             VARCHAR(10)    NOT NULL,

    -- Multi-currency conversions
    amount_eur           NUMERIC(12, 2),
    amount_abs_eur       NUMERIC(12, 2),
    eur_conversion_rate  NUMERIC(10, 6) DEFAULT 1.0,
    amount_bgn           NUMERIC(12, 2),
    amount_abs_bgn       NUMERIC(12, 2),

    -- Source identifiers (NULL for CSV imports)
    source_record_id     VARCHAR(64),                            -- app record id; matches edited records (unique index below)
    category_id          VARCHAR(64),

    description          TEXT,
    payee                VARCHAR(255),

    subcategory          VARCHAR(100) NOT NULL,
    category             VARCHAR(100),                            -- enriched via category_mapping
    classification       VARCHAR(20),

    -- Income semantics: NULL = expense row; REAL = genuine income stream
    -- (salary, dividends, child support); REFUND = expense offset logged as
    -- income in the source (reimbursements, purchase refunds).
    income_type          VARCHAR(10)  DEFAULT NULL CHECK (income_type IS NULL OR income_type IN ('REAL', 'REFUND')),

    account_name         VARCHAR(100),
    payment_method       VARCHAR(100),
    labels               VARCHAR(255),

    -- Derived calendar fields for analytics
    year                 INTEGER     NOT NULL,
    month                INTEGER     NOT NULL,
    quarter              INTEGER     NOT NULL,
    year_month           VARCHAR(7)  NOT NULL,
    day_of_week          INTEGER     NOT NULL,
    week_of_year         INTEGER     NOT NULL,
    is_weekend           BOOLEAN     NOT NULL,

    source_raw_id        BIGINT      REFERENCES bronze.transactions_raw(raw_id),
    created_at           TIMESTAMP   NOT NULL DEFAULT CURRENT_TIMESTAMP,
    created_by           VARCHAR(100) DEFAULT 'etl_pipeline'
);

CREATE INDEX IF NOT EXISTS idx_silver_date ON silver.transactions(transaction_date DESC);
CREATE INDEX IF NOT EXISTS idx_silver_hash ON silver.transactions(transaction_hash);
-- One row per app record (spec 008, migration 011); rows without an app id are not constrained.
CREATE UNIQUE INDEX IF NOT EXISTS uq_silver_source_record_id ON silver.transactions(source_record_id) WHERE source_record_id IS NOT NULL;

-- -----------------------------------------------------------------------------
-- 5. Gold - transaction-level intelligence (scores upserted by transformers)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gold.transaction_notability (
    transaction_hash         VARCHAR(64) PRIMARY KEY,
    transaction_date         DATE NOT NULL,
    subcategory              VARCHAR(100),
    amount_abs_eur           NUMERIC(12, 2) NOT NULL,
    hist_window_days         INTEGER NOT NULL DEFAULT 365,
    hist_n_txns              INTEGER NOT NULL DEFAULT 0,
    hist_avg_amount_eur      NUMERIC(12, 2),
    hist_std_amount_eur      NUMERIC(12, 2),
    hist_max_amount_eur      NUMERIC(12, 2),
    amount_z_score           NUMERIC(12, 4),
    is_new_subcategory       BOOLEAN NOT NULL DEFAULT FALSE,
    is_new_subcategory_max   BOOLEAN NOT NULL DEFAULT FALSE,
    notability_score         NUMERIC(12, 4),                     -- max(z,0) + 4*new_subcategory + 2*new_record
    notability_label         VARCHAR(50),
    notability_reason        TEXT,
    computed_at              TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    extra_stats              JSONB DEFAULT '{}'::jsonb
);

CREATE TABLE IF NOT EXISTS gold.transaction_save_potential (
    transaction_hash        VARCHAR(64) PRIMARY KEY,
    transaction_date        DATE NOT NULL,
    subcategory             VARCHAR(100),
    classification          VARCHAR(10),
    amount_abs_eur          NUMERIC(12, 2) NOT NULL,
    avoidability            NUMERIC(4, 2) NOT NULL,              -- WANT=1.0, NEED=0.4, MUST=0.05
    month_txn_count         INTEGER NOT NULL,
    hist_avg_monthly_count  NUMERIC(8, 2),
    freq_ratio              NUMERIC(8, 2),
    freq_excess             NUMERIC(8, 2),
    amount_z_score          NUMERIC(12, 4),
    amt_excess              NUMERIC(12, 4),
    save_potential_score    NUMERIC(12, 4),                      -- 3*avoidability + 2*freq_excess + 1*amt_excess
    save_potential_label    VARCHAR(30),
    save_potential_reason   TEXT,
    computed_at             TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- -----------------------------------------------------------------------------
-- 6. Metadata - pipeline run logs
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS metadata.pipeline_runs (
    run_id                   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_timestamp            TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    source_file              VARCHAR(255),
    file_size_bytes          BIGINT,
    file_modified_date       TIMESTAMP,
    status                   VARCHAR(50) NOT NULL CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED')),
    rows_extracted           INTEGER,
    rows_staged              INTEGER,
    rows_loaded_bronze       INTEGER,
    rows_loaded_silver       INTEGER,
    rows_skipped_duplicates  INTEGER,
    rows_failed_validation   INTEGER,
    start_time               TIMESTAMP NOT NULL,
    end_time                 TIMESTAMP,
    duration_seconds         NUMERIC(10, 2),
    error_message            TEXT,
    stack_trace              TEXT
);

-- -----------------------------------------------------------------------------
-- 7. Audit log - immutable change log for silver.transactions
-- -----------------------------------------------------------------------------
-- Records every out-of-band UPDATE/DELETE of a settled silver row (including
-- manual SQL corrections). INSERTs are not audited - bronze.transactions_raw
-- plus created_at/created_by already lineage ingestion. Pipeline writes are
-- excluded via the `audit.suppress` session flag (set by the loaders). SCD
-- Type 2 was deliberately rejected in favour of this log.
CREATE TABLE IF NOT EXISTS metadata.transaction_audit (
    audit_id          BIGSERIAL PRIMARY KEY,
    transaction_id    BIGINT      NOT NULL,                       -- silver id at change time; not stable across a full rebuild
    transaction_hash  VARCHAR(64) NOT NULL,                       -- hash at change time; an edit changes it, so follow a row by transaction_id
    change_timestamp  TIMESTAMP   NOT NULL DEFAULT CURRENT_TIMESTAMP,
    change_type       VARCHAR(10) NOT NULL CHECK (change_type IN ('UPDATE', 'DELETE')),
    changed_fields    TEXT[],                                     -- columns whose value changed (UPDATE only)
    old_values        JSONB,                                      -- UPDATE: changed cols before; DELETE: the whole removed row
    new_values        JSONB,                                      -- UPDATE: changed cols after; DELETE: NULL
    changed_by        VARCHAR(100) NOT NULL,                      -- audit.actor session setting, else the DB role
    change_reason     TEXT                                        -- optional audit.reason session setting
);

CREATE INDEX IF NOT EXISTS idx_transaction_audit_hash ON metadata.transaction_audit(transaction_hash);
CREATE INDEX IF NOT EXISTS idx_transaction_audit_time ON metadata.transaction_audit(change_timestamp DESC);

-- Trigger function: diffs OLD vs NEW, logs only the columns that actually
-- changed, and skips pipeline ingestion when audit.suppress = 'on'.
CREATE OR REPLACE FUNCTION metadata.fn_audit_transaction_change()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
DECLARE
    v_actor    TEXT := coalesce(current_setting('audit.actor', true), current_user);
    v_reason   TEXT := current_setting('audit.reason', true);
    v_old      JSONB;
    v_new      JSONB;
    v_changed  TEXT[] := ARRAY[]::TEXT[];
    v_old_diff JSONB := '{}'::JSONB;
    v_new_diff JSONB := '{}'::JSONB;
    k          TEXT;
BEGIN
    -- Pipeline ingestion is not an auditable correction - skip it.
    IF current_setting('audit.suppress', true) = 'on' THEN
        RETURN NULL;
    END IF;

    IF TG_OP = 'DELETE' THEN
        INSERT INTO metadata.transaction_audit
            (transaction_id, transaction_hash, change_type,
             changed_fields, old_values, new_values, changed_by, change_reason)
        VALUES
            (OLD.transaction_id, OLD.transaction_hash, 'DELETE',
             NULL, to_jsonb(OLD), NULL, v_actor, v_reason);
        RETURN NULL;
    END IF;

    -- TG_OP = 'UPDATE': diff old vs new, log only the columns that changed.
    v_old := to_jsonb(OLD);
    v_new := to_jsonb(NEW);

    FOR k IN SELECT jsonb_object_keys(v_new) LOOP
        IF (v_old -> k) IS DISTINCT FROM (v_new -> k) THEN
            v_changed  := array_append(v_changed, k);
            v_old_diff := v_old_diff || jsonb_build_object(k, v_old -> k);
            v_new_diff := v_new_diff || jsonb_build_object(k, v_new -> k);
        END IF;
    END LOOP;

    -- Nothing actually changed - don't log noise.
    IF array_length(v_changed, 1) IS NULL THEN
        RETURN NULL;
    END IF;

    INSERT INTO metadata.transaction_audit
        (transaction_id, transaction_hash, change_type,
         changed_fields, old_values, new_values, changed_by, change_reason)
    VALUES
        (NEW.transaction_id, NEW.transaction_hash, 'UPDATE',
         v_changed, v_old_diff, v_new_diff, v_actor, v_reason);
    RETURN NULL;
END;
$$;

DROP TRIGGER IF EXISTS trg_audit_transaction ON silver.transactions;
CREATE TRIGGER trg_audit_transaction
    AFTER UPDATE OR DELETE ON silver.transactions
    FOR EACH ROW
    EXECUTE FUNCTION metadata.fn_audit_transaction_change();

-- -----------------------------------------------------------------------------
-- 8. Official prices and the 12-month comparison (spec 012)
-- -----------------------------------------------------------------------------
-- Word-for-word copy of the block in migration 013. Prices and account owners
-- are filled by scripts/refresh_prices.py.
-- >>> spec 012
-- Official prices ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS silver.price_index (
    coicop_code  VARCHAR(20)    NOT NULL,
    month        DATE           NOT NULL CHECK (EXTRACT(DAY FROM month) = 1),
    index_value  NUMERIC(10, 2) NOT NULL CHECK (index_value > 0),
    released_at  TIMESTAMPTZ    NOT NULL,
    PRIMARY KEY (coicop_code, month)
);
COMMENT ON TABLE silver.price_index IS
    'Eurostat consumer price index (HICP), every category, latest release only. Replaced whole by scripts/refresh_prices.py, never patched: a new base year changes every value.';

CREATE TABLE IF NOT EXISTS silver.account_owner (
    account_name     VARCHAR(100) PRIMARY KEY,
    owner            VARCHAR(50)  NOT NULL,
    comparable_from  DATE
);
COMMENT ON TABLE silver.account_owner IS
    'Account -> owner. Filled from the owners block of config/accounts.yaml by scripts/refresh_prices.py; edit it there, not here.';
COMMENT ON COLUMN silver.account_owner.comparable_from IS
    'First month this owner''s spending was recorded the way it is today. Earlier months cannot show behaviour. NULL = all months are comparable.';

-- Which official price each subcategory follows -------------------------------
ALTER TABLE silver.category_mapping
    ADD COLUMN IF NOT EXISTS coicop_code VARCHAR(20)
    CONSTRAINT chk_coicop_code CHECK (coicop_code ~ '^(TOTAL|EXCLUDED|CP[0-9]{2,6})$');
COMMENT ON COLUMN silver.category_mapping.coicop_code IS
    'Official price followed: a COICOP code (ECOICOP version 2), TOTAL = overall inflation, EXCLUDED = left out on purpose, NULL = not decided. App spellings can stay NULL: loads never use them (spec 009).';

UPDATE silver.category_mapping m SET coicop_code = v.code
FROM (VALUES
    -- Food
    ('Groceries', 'CP01'), ('Food & Drinks', 'CP111'), ('Bar, cafe', 'CP111'),
    ('Restaurants & fast food', 'CP111'), ('Alcohol, tobacco', 'CP02'),
    -- Vehicle and transport
    ('Fuel', 'CP07222'),                                    -- petrol
    ('Vehicle maintenance', 'CP0723'), ('Vehicle insurance', 'CP1214'), ('Parking', 'CP07241'),
    ('Rentals', 'CP0724'), ('Vehicle', 'CP072'), ('Public transport', 'CP07321'),
    ('Long distance', 'CP07321'), ('Taxi', 'CP07322'), ('Business trips', 'CP073'), ('Transportation', 'CP073'),
    -- Home
    ('Energy, utilities', 'CP045'), ('Rent', 'CP0411'), ('Services', 'CP0444'),
    ('Maintenance, repairs', 'CP043'), ('Property insurance', 'CP1213'), ('Home, garden', 'CP05'),
    -- Communication
    ('Internet', 'CP0833'), ('Phone, cell phone', 'CP0832'), ('Postal services', 'CP0741'),
    ('Software, apps, games', 'CP08392'), ('TV, Streaming', 'CP08392'), ('Electronics, accessories', 'CP081'),
    -- Personal
    ('Clothes & shoes', 'CP03'), ('Drug-store, chemist', 'CP1312'), ('Health and beauty', 'CP1312'),
    ('Wellness, beauty', 'CP1313'), ('Jewels, accessories', 'CP132'),
    ('Health care, doctor', 'CP062'),                       -- outpatient: CP06 follows a hospital fee
    -- Leisure and learning
    ('Active sport, fitness', 'CP0946'), ('Culture, sport events', 'CP096'), ('Pets, animals', 'CP0932'),
    ('Stationary, tools', 'CP0974'), ('Education, development', 'CP10'),
    -- Financial services
    ('Charges, Fees', 'CP122'), ('Insurances', 'CP121'),
    -- No good match: follow overall inflation. Holidays are here because CP112 is domestic hotels only.
    ('Holiday, trips, hotels', 'TOTAL'), ('Books, audio, subscriptions', 'TOTAL'), ('Hobbies', 'TOTAL'),
    ('Free time', 'TOTAL'), ('Charity, gifts', 'TOTAL'), ('Gifts, joy', 'TOTAL'), ('Life events', 'TOTAL'),
    ('Kids', 'TOTAL'), ('Lottery, gambling', 'TOTAL'),
    -- Not consumption
    ('Child Support', 'EXCLUDED'), ('Loan, interests', 'EXCLUDED'), ('Mortgage', 'EXCLUDED'),
    ('Leasing', 'EXCLUDED'), ('Taxes', 'EXCLUDED'), ('Fines', 'EXCLUDED'), ('Advisory', 'EXCLUDED')
) AS v(subcategory, code)
WHERE m.subcategory = v.subcategory;

UPDATE silver.category_mapping SET coicop_code = 'EXCLUDED'
WHERE category IN ('Income', 'Investments', 'Transfers', 'Other');

-- View 1: this year against the same month last year --------------------------
-- One row per owner, month and subcategory. Every euro column can be summed
-- over any months and categories.
CREATE OR REPLACE VIEW gold.spending_vs_last_year AS
WITH prices_ready AS (      -- the last month that EVERY followed price has reached
    SELECT min(COALESCE(last_month, DATE '1900-01-01')) AS month
    FROM (SELECT m.coicop_code, max(p.month) AS last_month
          FROM silver.category_mapping m
          LEFT JOIN silver.price_index p USING (coicop_code)
          WHERE m.coicop_code <> 'EXCLUDED'
          GROUP BY m.coicop_code) c
), loaded AS (              -- a month is full once we hold its last day, or anything later
    SELECT a.owner,
           (date_trunc('month', min(t.transaction_date) - 1) + interval '1 month')::date AS first_month,
           (date_trunc('month', max(t.transaction_date) + 1) - interval '1 month')::date AS last_month
    FROM silver.transactions t
    JOIN silver.account_owner a USING (account_name)
    GROUP BY a.owner
), net AS (                 -- spending minus refunds
    SELECT a.owner, a.comparable_from, date_trunc('month', t.transaction_date)::date AS month,
           t.subcategory, m.coicop_code,
           sum(CASE t.transaction_type WHEN 'EXPENSE' THEN t.amount_abs_eur ELSE -t.amount_abs_eur END) AS spent
    FROM silver.transactions t
    JOIN silver.account_owner a    USING (account_name)
    JOIN silver.category_mapping m USING (subcategory)
    WHERE m.coicop_code <> 'EXCLUDED'
      AND (t.transaction_type = 'EXPENSE' OR t.income_type = 'REFUND')
    GROUP BY 1, 2, 3, 4, 5
), both_years AS (          -- each month's spending appears twice: as "this year", and a year later as "last year"
    SELECT owner, comparable_from, month, subcategory, coicop_code, 0 AS last_year, spent AS this_year
    FROM net
    UNION ALL
    SELECT owner, comparable_from, (month + interval '1 year')::date, subcategory, coicop_code, spent, 0
    FROM net
)
SELECT b.owner, b.month, b.subcategory,
       sum(b.last_year)                                   AS last_year,
       sum(b.last_year * n.index_value  / y.index_value)  AS last_year_at_my_prices,
       sum(b.last_year * tn.index_value / ty.index_value) AS last_year_at_official,
       sum(b.this_year)                                   AS this_year,
       bool_and(COALESCE(b.month - interval '1 year' >= b.comparable_from, true)) AS comparable
FROM both_years b
JOIN loaded l USING (owner)
JOIN prices_ready r        ON b.month <= r.month
JOIN silver.price_index n  ON n.coicop_code  = b.coicop_code AND n.month  = b.month
JOIN silver.price_index y  ON y.coicop_code  = b.coicop_code AND y.month  = b.month - interval '1 year'
JOIN silver.price_index tn ON tn.coicop_code = 'TOTAL'       AND tn.month = b.month
JOIN silver.price_index ty ON ty.coicop_code = 'TOTAL'       AND ty.month = b.month - interval '1 year'
WHERE b.month BETWEEN l.first_month + interval '1 year' AND l.last_month
GROUP BY b.owner, b.month, b.subcategory;
COMMENT ON VIEW gold.spending_vs_last_year IS
    'Spending after refunds against the same month a year earlier, with last year repriced at my categories'' prices and at official inflation. Single months are noisy: read gold.spending_12_months.';

-- View 2: the same over the 12 months ending in `month` -------------------------
-- last_year + my_prices + my_choices = this_year, always.
-- My inflation at any level = sum(my_prices) / sum(last_year).
CREATE OR REPLACE VIEW gold.spending_12_months AS
WITH monthly AS MATERIALIZED (   -- work view 1 out once, not once per month
    SELECT * FROM gold.spending_vs_last_year
), months AS (
    SELECT owner, month, min(month) OVER (PARTITION BY owner) AS first_month
    FROM (SELECT DISTINCT owner, month FROM monthly) d
)
SELECT w.owner, w.month, v.subcategory,
       sum(v.last_year)                                               AS last_year,
       sum(v.last_year_at_my_prices - v.last_year)                    AS my_prices,
       sum(v.last_year_at_official  - v.last_year)                    AS official_prices,
       sum(v.this_year - v.last_year_at_my_prices)                    AS my_choices,
       sum(v.this_year)                                               AS this_year,
       count(*) FILTER (WHERE v.this_year > v.last_year_at_my_prices) AS months_higher,
       bool_and(v.comparable)                                         AS comparable
FROM months w
JOIN monthly v
  ON v.owner = w.owner AND v.month BETWEEN w.month - interval '11 months' AND w.month
WHERE w.month >= w.first_month + interval '11 months'
GROUP BY w.owner, w.month, v.subcategory;
COMMENT ON VIEW gold.spending_12_months IS
    'The view to read and chart: 12 months ending in month against the 12 before, split into prices and my own choices (more, better or different).';

-- View 3: does pay keep up? -----------------------------------------------------
CREATE OR REPLACE VIEW gold.pay_vs_prices AS
WITH pay AS (
    SELECT a.owner, date_trunc('month', t.transaction_date)::date AS month, sum(t.amount_abs_eur) AS pay
    FROM silver.transactions t
    JOIN silver.account_owner a USING (account_name)
    WHERE t.transaction_type = 'INCOME' AND t.subcategory = 'Wage, invoices'
    GROUP BY 1, 2
), price AS (
    SELECT owner, month,
           sum(my_prices)       / NULLIF(sum(last_year), 0) AS my_inflation,
           sum(official_prices) / NULLIF(sum(last_year), 0) AS official_inflation,
           sum(this_year)                                   AS spent,
           bool_and(comparable)                             AS comparable
    FROM gold.spending_12_months
    GROUP BY owner, month
), joined AS (
    SELECT p.owner, p.month, p.my_inflation, p.official_inflation, p.spent, p.comparable,
           sum(y.pay) FILTER (WHERE y.month >  p.month - interval '12 months') AS pay_now,
           sum(y.pay) FILTER (WHERE y.month <= p.month - interval '12 months') AS pay_before
    FROM price p
    LEFT JOIN pay y ON y.owner = p.owner AND y.month > p.month - interval '24 months' AND y.month <= p.month
    GROUP BY 1, 2, 3, 4, 5, 6
)
SELECT owner, month, my_inflation, official_inflation,
       pay_now / NULLIF(pay_before, 0) - 1                      AS pay_growth,
       pay_now / NULLIF(pay_before, 0) / (1 + my_inflation) - 1 AS real_pay_growth,
       spent / NULLIF(pay_now, 0)                               AS spending_share_of_pay,
       comparable
FROM joined;
COMMENT ON VIEW gold.pay_vs_prices IS
    '12-month growth in wages against my own inflation (both as fractions: 0.05 = 5%).';
-- <<< spec 012

-- Migration 014: furnishings booked under 'Collections' count as spending.
UPDATE silver.category_mapping SET coicop_code = 'CP05' WHERE subcategory = 'Collections';

-- -----------------------------------------------------------------------------
-- 9. Grants - replace :admin_role with your Postgres role before running
-- -----------------------------------------------------------------------------
GRANT ALL PRIVILEGES ON ALL TABLES    IN SCHEMA staging,  bronze, silver, gold, metadata TO :admin_role;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA staging,  bronze, silver, gold, metadata TO :admin_role;
GRANT USAGE                           ON SCHEMA staging,  bronze, silver, gold, metadata TO :admin_role;
