# Scoring Models

## Purpose
Gold scoring tables surface transaction-level intelligence beyond raw spending totals.

## Model 1: Transaction Notability
Table: `gold.transaction_notability`

### Question Answered
"Which transactions are unusual vs my normal trend?"

### Inputs
- `transaction_hash`
- `transaction_date`
- `subcategory`
- `amount_abs_eur`

### Window
- 365-day rolling lookback per subcategory.
- Baseline includes prior rows only in deterministic order `(transaction_date, transaction_hash)`.

### Core Components
- `amount_z_score = (amount - hist_avg) / hist_std` when `hist_std > 0`
- New-category and new-record flags

### Final Ranking
`notability_score = max(z, 0) + 4*new_subcategory + 2*new_record`

### Labels
- New Category
- Insufficient History
- Extreme Outlier (z >= 3)
- High Outlier (z >= 2)
- Above Average (z >= 1)
- New Record
- Normal

---

## Model 2: Transaction Save Potential
Table: `gold.transaction_save_potential`

### Question Answered
"Where could I have reasonably saved money?"

### Inputs
- `classification` (`WANT`, `NEED`, `MUST`)
- monthly transaction frequency in subcategory
- amount z-score (same 365-day baseline concept)

### Classification Map (Avoidability)
- WANT = 1.0
- NEED = 0.4
- MUST = 0.05
- Missing/unmapped defaults to NEED behavior

### Frequency Signal
- `month_txn_count` for `(year_month, subcategory)`
- `hist_avg_monthly_count` from prior months in 365-day window
- `freq_ratio = month_txn_count / hist_avg_monthly_count`
- `freq_excess = max(freq_ratio - 1, 0)` (capped at 3.0)

### Amount Signal
- `amt_excess = max(amount_z_score, 0)` (capped at 5.0)

### Final Ranking
`save_potential_score = 3*avoidability + 2*freq_excess + 1*amt_excess`

### Labels
- High Save Potential (>= 5)
- Medium Save Potential (>= 3)
- Low Save Potential (>= 1)
- Minimal (< 1)

---

## Model 3: Same Life, Today's Prices (spec 012)
Views: `gold.spending_12_months` (the main one), `gold.pay_vs_prices`, `gold.spending_vs_last_year`

### Question Answered
"My spending changed. Was it prices, or was it me?"

### How It Works
1. Take what you spent a year ago in each category, after refunds.
2. Reprice it with that category's official price change (Eurostat). This is what the same life costs today.
3. Whatever is left between that and your actual spending is your own choices.

It refreshes by itself after every successful load, which also prints the result. Nothing to enter by hand. The exact rules are in `docs/02_DATA_CONTRACTS.md`; messages that ask for a fix are explained in `docs/04_RUNBOOK.md`.

### Example (invented numbers)
12 months to November, compared with the 12 months before, in EUR:

| subcategory | last_year | my_prices | official_prices | my_choices | this_year | months_higher |
|---|---|---|---|---|---|---|
| Groceries | 2,400 | +120 | +72 | +180 | 2,700 | 9 |
| Fuel | 1,000 | +150 | +30 | −50 | 1,100 | 5 |
| Clothes & shoes | 600 | +6 | +18 | −206 | 400 | 2 |
| **Total** | **4,000** | **+276** | **+120** | **−76** | **4,200** | |

How to read it:
- **Groceries:** 300 more, of which 120 is prices and 180 is choices. Higher in 9 of 12 months, so it is a habit, not one big shop.
- **Fuel:** 100 more, but all of it is prices. At last year's prices you bought less.
- **Total:** the same life costs 6.9% more (276 / 4,000), against official inflation of 3.0% (120 / 4,000). Your choices took 76 off.

### Columns of `gold.spending_12_months`
One row per `owner`, `month` and `subcategory`. `month` is the **last** month of the 12.

| Column | Meaning |
|---|---|
| `last_year` | Spending in the 12 months before, after refunds |
| `my_prices` | Euros added because the prices of this category rose |
| `official_prices` | Euros that average official inflation would have added |
| `my_choices` | The rest: buying more, better or different. Negative = you cut back |
| `this_year` | Spending in these 12 months. Always `last_year + my_prices + my_choices` |
| `months_higher` | In how many of the 12 months you spent more than last year's basket would have cost. 8 or more = steady |
| `comparable` | `false` when recording changed during the period, so `my_choices` can't be trusted |

### Ready-made Queries
Replace `'me'` with an owner name from `config/accounts.yaml`.

Where did my own choices change most?
```sql
SELECT subcategory, round(last_year) AS last_year, round(my_prices) AS prices,
       round(my_choices) AS choices, round(this_year) AS this_year, months_higher
FROM gold.spending_12_months
WHERE owner = 'me' AND comparable
  AND month = (SELECT max(month) FROM gold.spending_12_months WHERE owner = 'me')
ORDER BY abs(my_choices) DESC
LIMIT 10;
```

Which spending is growing as a habit?
```sql
SELECT subcategory, round(my_choices) AS choices, months_higher
FROM gold.spending_12_months
WHERE owner = 'me' AND comparable AND my_choices >= 200 AND months_higher >= 8
  AND month = (SELECT max(month) FROM gold.spending_12_months WHERE owner = 'me')
ORDER BY my_choices DESC;
```

Is my inflation above the official rate, and does my pay keep up?
```sql
SELECT month, round(100 * my_inflation, 1) AS my_inflation, round(100 * official_inflation, 1) AS official,
       round(100 * pay_growth, 1) AS pay_growth, round(100 * real_pay_growth, 1) AS real_pay_growth
FROM gold.pay_vs_prices
WHERE owner = 'me'
ORDER BY month DESC
LIMIT 12;
```

What happened month by month in one category?
```sql
SELECT month, round(last_year_at_my_prices) AS same_basket_today, round(this_year) AS spent
FROM gold.spending_vs_last_year
WHERE owner = 'me' AND subcategory = 'Groceries'
ORDER BY month DESC
LIMIT 12;
```

### In Tableau
Add each view as its own data source and don't join them.

| Sheet | View | Build |
|---|---|---|
| Prices or me? | `spending_12_months` | Bars by `subcategory`, `my_prices` and `my_choices` side by side, filtered to **one** `month` |
| My inflation over time | `pay_vs_prices` | Lines of `my_inflation` and `official_inflation` by `month` |
| Does pay keep up? | `pay_vs_prices` | Line of `real_pay_growth` with a reference line at 0 |
| Look into one category | `spending_vs_last_year` | `last_year_at_my_prices` against `this_year` by `month` |

My inflation for any selection: `SUM([my_prices]) / SUM([last_year])`.

### Mistakes to Avoid
- **Don't add up several months of `spending_12_months`.** The periods overlap, so the same euro would count up to 12 times. For free date ranges, sum `spending_vs_last_year`.
- **Filter to one `owner`,** and to `comparable` whenever you show `my_choices`.
- **Don't judge by a single month,** or by the sign of the total: one large purchase can flip it. Read the categories.
- **It uses average official prices.** It can't tell whether your own shop became more expensive than others.

---

## Operational Notes
- Incremental runs upsert only newly inserted expense hashes.
- Full refresh scripts recompute all expense rows.
- Any formula/weight update should be logged in `docs/05_DECISIONS_LOG.md` and `docs/06_CHANGELOG.md`.
