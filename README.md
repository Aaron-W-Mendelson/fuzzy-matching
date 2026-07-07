# Fuzzy Matching Credit Card Demo

Companion code for the Medium article. This repo contains two SQL scripts that build and run a 4-stage fuzzy matching pipeline in Snowflake, using 1,000 synthetic payment records as the test dataset.

## Prerequisites

- A Snowflake account with **Cortex AI features enabled** (required for Cortex Search and `AI_COMPLETE`)
- `SYSADMIN` role (or equivalent privileges to create databases, warehouses, and Cortex Search services)

## Files

| File | Purpose |
|------|---------|
| `setup.sql` | Creates infrastructure and generates the synthetic dataset |
| `demo.sql` | Runs the 4-stage matching pipeline and evaluates accuracy |

## Quickstart

### Step 1 — Run `setup.sql`

Run the entire file in Snowsight (or your preferred SQL client). This will:

1. Create database `FUZZY_MATCHING_DEMO`, schema `PUBLIC`, and warehouse `FUZZY_MATCHING_WH` (XSmall, auto-suspend 60s)
2. Populate a **golden cards** reference table (~120 canonical credit card products across Visa, Mastercard, Amex, Discover, and co-branded issuers)
3. Generate **1,000 raw payment records** with intentional noise — the `card_name` column contains dirty strings that mimic real-world data quality issues

The payment records are bucketed by how hard they are to match:

| Bucket | ~Share | What makes them hard |
|--------|--------|----------------------|
| A | 53% | Casing, whitespace, common abbreviations (AMEX, MC, DISC), filler words |
| B | 28% | Typos, partial names, word reordering, informal nicknames |
| C | 12% | Heavy abbreviations (CSP, CFU, BCE), mangled strings, slang |
| D | 7% | Genuinely unknown cards (PayPal Credit, Affirm, Apple Card, etc.) — review queue |

Each row includes hidden ground truth columns (`_true_card_id`, `_true_bucket`, `_variant_id`) used for accuracy measurement in Section 6 of `demo.sql`.

### Step 2 — Run `demo.sql` (section by section)

The pipeline has 4 stages. Run each section in order and check the row counts between stages.

**Section 1 — Normalized Exact Match**

Normalizes both the payment `card_name` and the golden `canonical_card_name` (uppercase, collapse whitespace, expand abbreviations, strip filler words, remove punctuation) and joins on the result. Fast hash-join with no distance functions. Catches ~53% of records.

**Section 2 — Cortex Search**

For records still unmatched, creates a Cortex Search Service on the golden cards table and retrieves the top-5 semantic candidates per payment record using `CORTEX_SEARCH_BATCH`. Accepts the top-1 result if `cosine_similarity >= 0.60`.

> **Important:** After running the `CREATE CORTEX SEARCH SERVICE` statement, wait **2–3 minutes** for the index to build before running Section 2.3.

**Section 3 — Jaro-Winkler**

Takes Cortex Search's top-5 candidates for the remaining unmatched records and scores them with `JAROWINKLER_SIMILARITY`. Accepts the best candidate if `jw_score >= 0.75`. This catches typos and truncations that semantic search misses — and because it only runs on the pre-filtered candidate list (not a full cross-join), it stays O(n×5).

**Section 4 — AI_COMPLETE**

Passes the hardest remaining cases to `AI_COMPLETE('claude-sonnet-4-6', ...)` with the top-5 Cortex Search candidates in the prompt. The LLM resolves abbreviations (CSP, VX, "Black Card"), slang, and mangled strings that neither cosine similarity nor character distance can handle. Returns structured JSON with `matched_name`, `confidence`, `is_unknown`, and `reasoning`.

**Section 5 — Final Output & Review Queue**

Builds `final_matched_payments` (union of all confident matches from all 4 stages) and a `review_queue` view for records flagged as unknown or low-confidence by the LLM.

**Section 6 — Accuracy Evaluation**

Uses the `_true_card_id` ground truth column to measure per-stage precision. Confirms all 1,000 payments are accounted for across the matched table and review queue.

## Pipeline summary

```
raw_payments (1,000 rows)
        │
        ▼
Stage 1: Normalized Exact Match  ──────────────► ~530 matched
        │ (remainder)
        ▼
Stage 2: Cortex Search (cosine ≥ 0.60)  ───────► ~280 matched
        │ (remainder)
        ▼
Stage 3: Jaro-Winkler on candidates (JW ≥ 0.75) ► ~120 matched
        │ (remainder)
        ▼
Stage 4: AI_COMPLETE (confidence ≥ 0.70)  ─────► ~50–60 matched
        │ (low confidence / unknown)
        ▼
Review Queue  ──────────────────────────────────► ~70 flagged
```

## Cost notes

- The warehouse is XSmall with auto-suspend. Setup and the first three pipeline stages are inexpensive.
- Stage 4 calls `AI_COMPLETE` once per unmatched record (~120 records after Stage 3). Cortex AI token consumption is modest at this scale.
- The Cortex Search Service incurs a small ongoing cost while it exists. Drop it when you're done: `DROP CORTEX SEARCH SERVICE IF EXISTS FUZZY_MATCHING_DEMO.PUBLIC.GOLDEN_CARD_SEARCH;`

## Cleanup

```sql
DROP DATABASE IF EXISTS FUZZY_MATCHING_DEMO;
DROP WAREHOUSE IF EXISTS FUZZY_MATCHING_WH;
```
