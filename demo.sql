-- ===========================================================================
-- FUZZY MATCHING CREDIT CARD DEMO — 4-STAGE PIPELINE
-- ===========================================================================
--
-- Prerequisites: Run setup.sql first to create infrastructure and data.
--
-- This script executes a 4-stage matching pipeline:
--   Stage 1: Normalized Exact Match (fast, hash-join)
--   Stage 2: Cortex Search (semantic retrieval — scalable candidate generation)
--   Stage 3: Jaro-Winkler (character-level scoring on Cortex's candidates)
--   Stage 4: AI_COMPLETE (LLM-based matching for the hardest cases)
--
-- Pipeline logic:
--   - Stage 1 catches records that are the same string after normalization.
--   - Stage 2 uses Cortex Search to find top-5 semantic candidates for the rest.
--     Accepts the top-1 if cosine >= 0.60 (high-precision cutoff).
--   - Stage 3 takes Stage 2's candidate list for remaining unmatched records
--     and applies Jaro-Winkler scoring. Accepts if JW >= 0.75.
--   - Stage 4 sends the hardest cases to an LLM with the top-5 candidates.
--
-- Sections:
--   1. Stage 1: Normalized Exact Match
--   2. Stage 2: Cortex Search
--   3. Stage 3: Jaro-Winkler (re-ranker on Cortex candidates)
--   4. Stage 4: AI_COMPLETE (LLM-based matching)
--   5. Final Matched Output & Review Queue
--   6. Accuracy Evaluation
--
-- ===========================================================================

USE WAREHOUSE FUZZY_MATCHING_WH;
USE DATABASE FUZZY_MATCHING_DEMO;
USE SCHEMA PUBLIC;


-- ===========================================================================
-- SECTION 1: STAGE 1 — NORMALIZED EXACT MATCH
-- ===========================================================================
-- 
-- Normalize both card_name and golden canonical_card_name by:
--   1. UPPER + TRIM
--   2. Collapse multiple whitespace to single space
--   3. Expand abbreviations: AMEX → AMERICAN EXPRESS, MC → MASTERCARD,
--      DISC → DISCOVER
--   4. Strip filler words: CREDIT CARD, CREDIT, CARD (whole words at end)
--   5. Remove punctuation (periods, commas, dashes)
--   6. Final collapse of whitespace + trim
--
-- Then JOIN on the normalized strings. No cross-join, no distance functions.
-- ===========================================================================

CREATE OR REPLACE TABLE stage1_string_match AS
WITH
normalized_payments AS (
    SELECT
        payment_id,
        card_name,
        TRIM(REGEXP_REPLACE(
            REGEXP_REPLACE(
                REGEXP_REPLACE(
                    REGEXP_REPLACE(
                        REGEXP_REPLACE(
                            REGEXP_REPLACE(
                                REGEXP_REPLACE(
                                    REGEXP_REPLACE(
                                        REGEXP_REPLACE(
                                            UPPER(TRIM(card_name)),
                                            '\\s+', ' '
                                        ),
                                        '(^|\\s)AMEX($|\\s)', ' AMERICAN EXPRESS '
                                    ),
                                    '(^|\\s)MC($|\\s)', ' MASTERCARD '
                                ),
                                '(^|\\s)DISC($|\\s)', ' DISCOVER '
                            ),
                            '\\s+CREDIT\\s+CARD\\s*$', ''
                        ),
                        '\\s+CREDIT\\s*$', ''
                    ),
                    '\\s+CARD\\s*$', ''
                ),
                '[.,\\-]', ' '
            ),
            '\\s+', ' '
        )) AS norm_name
    FROM raw_payments
),
normalized_golden AS (
    SELECT
        card_id,
        canonical_card_name,
        TRIM(REGEXP_REPLACE(
            REGEXP_REPLACE(
                REGEXP_REPLACE(
                    REGEXP_REPLACE(
                        REGEXP_REPLACE(
                            REGEXP_REPLACE(
                                REGEXP_REPLACE(
                                    REGEXP_REPLACE(
                                        REGEXP_REPLACE(
                                            UPPER(TRIM(canonical_card_name)),
                                            '\\s+', ' '
                                        ),
                                        '(^|\\s)AMEX($|\\s)', ' AMERICAN EXPRESS '
                                    ),
                                    '(^|\\s)MC($|\\s)', ' MASTERCARD '
                                ),
                                '(^|\\s)DISC($|\\s)', ' DISCOVER '
                            ),
                            '\\s+CREDIT\\s+CARD\\s*$', ''
                        ),
                        '\\s+CREDIT\\s*$', ''
                    ),
                    '\\s+CARD\\s*$', ''
                ),
                '[.,\\-]', ' '
            ),
            '\\s+', ' '
        )) AS norm_name
    FROM golden_cards
)
SELECT
    p.payment_id,
    p.card_name,
    g.canonical_card_name AS matched_golden_name,
    g.card_id,
    1.0 AS match_score,
    'EXACT_NORMALIZED' AS match_method
FROM normalized_payments p
JOIN normalized_golden g ON p.norm_name = g.norm_name;

-- How many matched in Stage 1?
SELECT
    (SELECT COUNT(*) FROM raw_payments)              AS total_payments,
    (SELECT COUNT(*) FROM stage1_string_match)       AS stage1_matched,
    ROUND(stage1_matched / total_payments * 100, 1)  AS stage1_pct;


-- ===========================================================================
-- SECTION 2: STAGE 2 — CORTEX SEARCH (semantic retrieval)
-- ===========================================================================
-- 
-- For records that did NOT match in Stage 1, use Cortex Search to find
-- the top-5 semantic candidates. This is O(n) — it scales regardless
-- of how many golden cards exist because it queries a pre-built index.
--
-- Accept the top-1 match if cosine_similarity >= 0.60 (high precision).
-- Store all top-5 candidates for use by Stages 3 and 4.
--
-- *** IMPORTANT: After creating the Cortex Search Service, wait
-- *** 2-3 minutes for the service to build its index before running
-- *** the batch queries.
-- ===========================================================================

-- ---------------------------------------------------------------------------
-- 2.1  Identify unmatched records from Stage 1
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TABLE unmatched_after_stage1 AS
SELECT payment_id, card_name
FROM raw_payments
WHERE payment_id NOT IN (SELECT payment_id FROM stage1_string_match);

SELECT COUNT(*) AS unmatched_after_stage1 FROM unmatched_after_stage1;


-- ---------------------------------------------------------------------------
-- 2.2  Create the Cortex Search Service on golden_cards
-- ---------------------------------------------------------------------------
CREATE OR REPLACE CORTEX SEARCH SERVICE golden_card_search
    ON canonical_card_name
    ATTRIBUTES card_id, card_network, card_tier
    WAREHOUSE = FUZZY_MATCHING_WH
    TARGET_LAG = '1 hour'
    AS (
        SELECT
            canonical_card_name,
            card_id,
            card_network,
            card_tier
        FROM golden_cards
    );

-- *** Wait 2-3 minutes for the service to build its index before proceeding ***


-- ---------------------------------------------------------------------------
-- 2.3  Retrieve top-5 candidates per unmatched record
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TABLE stage2_candidates AS
SELECT
    q.payment_id,
    q.card_name,
    r.canonical_card_name,
    r.card_id,
    r.card_network,
    r.card_tier,
    PARSE_JSON(r.METADATA$RESULT_DETAIL):scores:cosine_similarity::FLOAT AS cosine_score,
    ROW_NUMBER() OVER (PARTITION BY q.payment_id ORDER BY cosine_score DESC) AS candidate_rank
FROM unmatched_after_stage1 q,
    LATERAL CORTEX_SEARCH_BATCH(
        service_name => 'FUZZY_MATCHING_DEMO.PUBLIC.GOLDEN_CARD_SEARCH',
        query        => q.card_name,
        limit        => 5,
        options      => OBJECT_CONSTRUCT('scoring_config', OBJECT_CONSTRUCT())
    ) AS r;


-- ---------------------------------------------------------------------------
-- 2.4  Stage 2 matches: top-1 candidate with cosine >= 0.60
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TABLE stage2_cortex_search AS
SELECT
    payment_id,
    card_name,
    canonical_card_name AS matched_golden_name,
    card_id,
    cosine_score        AS match_score,
    'CORTEX_SEARCH'     AS match_method
FROM stage2_candidates
WHERE candidate_rank = 1
  AND cosine_score >= 0.60;

-- How many matched in Stage 2?
SELECT
    (SELECT COUNT(*) FROM unmatched_after_stage1)    AS stage2_input,
    (SELECT COUNT(*) FROM stage2_cortex_search)      AS stage2_matched,
    ROUND(stage2_matched / NULLIF(stage2_input, 0) * 100, 1) AS stage2_pct;

-- Sample matches
SELECT * FROM stage2_cortex_search ORDER BY match_score ASC LIMIT 20;


-- ===========================================================================
-- SECTION 3: STAGE 3 — JARO-WINKLER (re-ranker on Cortex candidates)
-- ===========================================================================
-- 
-- For records still unmatched after Stage 2, we already have top-5
-- candidates from Cortex Search. Rather than a full cross-join, we
-- compute Jaro-Winkler ONLY on those pre-filtered candidates.
--
-- This is O(n×5) — fast at any scale. JW excels at catching typos,
-- truncations, and character-level variations that semantic search misses.
--
-- Accept if JW >= 0.75 on the best candidate.
-- ===========================================================================

-- ---------------------------------------------------------------------------
-- 3.1  Score the Cortex candidates with Jaro-Winkler
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TABLE stage3_jw_scored AS
SELECT
    c.payment_id,
    c.card_name,
    c.canonical_card_name,
    c.card_id,
    c.card_network,
    c.card_tier,
    c.cosine_score,
    JAROWINKLER_SIMILARITY(c.card_name, c.canonical_card_name) / 100.0 AS jw_score,
    ROW_NUMBER() OVER (PARTITION BY c.payment_id ORDER BY jw_score DESC) AS jw_rank
FROM stage2_candidates c
WHERE c.payment_id NOT IN (SELECT payment_id FROM stage2_cortex_search);


-- ---------------------------------------------------------------------------
-- 3.2  Stage 3 matches: top-1 by JW score if >= 0.75
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TABLE stage3_jaro_winkler AS
SELECT
    payment_id,
    card_name,
    canonical_card_name AS matched_golden_name,
    card_id,
    jw_score            AS match_score,
    'JARO_WINKLER'      AS match_method
FROM stage3_jw_scored
WHERE jw_rank = 1
  AND jw_score >= 0.75;

-- How many matched in Stage 3?
SELECT
    (SELECT COUNT(*) FROM unmatched_after_stage1) - (SELECT COUNT(*) FROM stage2_cortex_search) AS stage3_input,
    (SELECT COUNT(*) FROM stage3_jaro_winkler)    AS stage3_matched,
    ROUND(stage3_matched / NULLIF(stage3_input, 0) * 100, 1) AS stage3_pct;

-- Sample matches
SELECT * FROM stage3_jaro_winkler ORDER BY match_score ASC LIMIT 20;


-- ===========================================================================
-- SECTION 4: STAGE 4 — AI_COMPLETE (LLM-based matching)
-- ===========================================================================
-- 
-- For records still unmatched after Stages 2 & 3, pass the top-5
-- candidates (from Cortex Search) to an LLM for intelligent matching.
-- The LLM can reason about abbreviations, slang, and context that
-- neither cosine similarity nor character distance can resolve.
-- ===========================================================================

-- ---------------------------------------------------------------------------
-- 4.1  Identify records still unmatched after Stages 2 & 3
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TABLE stage4_candidates AS
SELECT
    c.payment_id,
    c.card_name,
    c.canonical_card_name,
    c.card_id,
    c.card_network,
    c.card_tier,
    c.cosine_score,
    JAROWINKLER_SIMILARITY(c.card_name, c.canonical_card_name) / 100.0 AS jw_score
FROM stage2_candidates c
WHERE c.payment_id NOT IN (SELECT payment_id FROM stage2_cortex_search)
  AND c.payment_id NOT IN (SELECT payment_id FROM stage3_jaro_winkler);

SELECT COUNT(DISTINCT payment_id) AS unmatched_after_stage3 FROM stage4_candidates;


-- ---------------------------------------------------------------------------
-- 4.2  Build prompts and call AI_COMPLETE with structured output
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TABLE stage4_ai_complete AS
WITH candidate_lists AS (
    SELECT
        payment_id,
        card_name,
        LISTAGG(
            '  - "' || canonical_card_name || '" (id=' || card_id || ', network=' || card_network || ', tier=' || card_tier || ', cosine=' || ROUND(cosine_score, 3) || ', jw=' || ROUND(jw_score, 3) || ')',
            '\n'
        ) WITHIN GROUP (ORDER BY cosine_score DESC) AS candidates_text
    FROM stage4_candidates
    GROUP BY payment_id, card_name
),
prompts AS (
    SELECT
        payment_id,
        card_name,
        'You are a credit card product matching expert. Determine whether the card name from a payment record matches one of the candidate golden card products, or if it is genuinely unknown/unidentifiable.\n\n'
        || 'Card name from payment record:\n  "' || card_name || '"\n\n'
        || 'Top candidate golden card products (ranked by search relevance):\n'
        || candidates_text || '\n\n'
        || 'Rules:\n'
        || '- Common abbreviations: CSP=Chase Sapphire Preferred, CSR=Chase Sapphire Reserve, CFU=Chase Freedom Unlimited, CFF=Chase Freedom Flex, BCE=Blue Cash Everyday, BCP=Blue Cash Preferred, VX=Venture X, QS=Quicksilver.\n'
        || '- If the card name clearly refers to a candidate (accounting for typos, abbreviations, informal names, slang like "Black Card"=Centurion, wrong network attribution), set is_unknown=false and return the matched canonical name exactly as shown.\n'
        || '- If none of the candidates are a plausible match (e.g., "Store Credit Card", "PayPal Credit", "Affirm"), set is_unknown=true and set matched_name to your best guess at what the card might be.\n'
        || '- Set confidence between 0.0 and 1.0.\n'
        || '- Respond with JSON only: {"matched_name":"...","confidence":0.9,"is_unknown":false,"reasoning":"..."}'
        AS prompt
    FROM candidate_lists
),
llm_results AS (
    SELECT
        payment_id,
        card_name,
        TRY_PARSE_JSON(AI_COMPLETE('claude-sonnet-4-6', prompt)) AS result
    FROM prompts
)
SELECT
    payment_id,
    card_name,
    result:matched_name::VARCHAR    AS matched_golden_name,
    result:confidence::FLOAT        AS confidence,
    result:is_unknown::BOOLEAN      AS is_unknown,
    result:reasoning::VARCHAR       AS reasoning,
    g.card_id,
    'AI_COMPLETE' AS match_method
FROM llm_results lr
LEFT JOIN golden_cards g
    ON g.canonical_card_name = lr.result:matched_name::VARCHAR
WHERE result IS NOT NULL;

-- How many matched vs. flagged as unknown?
SELECT
    COUNT(*)                                        AS stage4_total,
    COUNT_IF(NOT is_unknown AND confidence >= 0.7)  AS stage4_confident_match,
    COUNT_IF(is_unknown)                            AS stage4_unknown_card,
    COUNT_IF(NOT is_unknown AND confidence < 0.7)   AS stage4_low_confidence
FROM stage4_ai_complete;


-- ===========================================================================
-- SECTION 5: FINAL MATCHED OUTPUT & REVIEW QUEUE
-- ===========================================================================

-- ---------------------------------------------------------------------------
-- 5.1  Review queue: records that need human attention
-- ---------------------------------------------------------------------------
CREATE OR REPLACE VIEW review_queue AS
SELECT
    payment_id,
    card_name,
    matched_golden_name  AS llm_best_guess,
    confidence,
    is_unknown,
    reasoning,
    CASE
        WHEN is_unknown               THEN 'UNKNOWN CARD — confirm identity'
        WHEN confidence < 0.7         THEN 'LOW CONFIDENCE — verify match manually'
        ELSE 'UNEXPECTED'
    END AS review_reason
FROM stage4_ai_complete
WHERE is_unknown = TRUE
   OR confidence < 0.7;

SELECT * FROM review_queue ORDER BY is_unknown DESC, confidence ASC;


-- ---------------------------------------------------------------------------
-- 5.2  Final matched payments: union of all confident matches
-- ---------------------------------------------------------------------------
CREATE OR REPLACE TABLE final_matched_payments AS

-- Stage 1: Normalized exact matches (score = 1.0)
SELECT payment_id, card_name, matched_golden_name, card_id, match_score::FLOAT AS match_score, match_method
FROM stage1_string_match

UNION ALL

-- Stage 2: Cortex Search matches (cosine >= 0.60)
SELECT payment_id, card_name, matched_golden_name, card_id, match_score, match_method
FROM stage2_cortex_search

UNION ALL

-- Stage 3: Jaro-Winkler matches (JW >= 0.75)
SELECT payment_id, card_name, matched_golden_name, card_id, match_score, match_method
FROM stage3_jaro_winkler

UNION ALL

-- Stage 4: AI_COMPLETE confident matches (not unknown, confidence >= 0.7)
SELECT payment_id, card_name, matched_golden_name, card_id, confidence AS match_score, match_method
FROM stage4_ai_complete
WHERE is_unknown = FALSE
  AND confidence >= 0.7;


-- ---------------------------------------------------------------------------
-- 5.3  Funnel summary
-- ---------------------------------------------------------------------------
WITH stage_counts AS (
    SELECT 'Stage 1: Normalized Match' AS stage, COUNT(*) AS matched FROM stage1_string_match
    UNION ALL
    SELECT 'Stage 2: Cortex Search'    AS stage, COUNT(*) AS matched FROM stage2_cortex_search
    UNION ALL
    SELECT 'Stage 3: Jaro-Winkler'     AS stage, COUNT(*) AS matched FROM stage3_jaro_winkler
    UNION ALL
    SELECT 'Stage 4: AI_COMPLETE'      AS stage, COUNT(*) AS matched FROM stage4_ai_complete WHERE is_unknown = FALSE AND confidence >= 0.7
    UNION ALL
    SELECT 'Review Queue'              AS stage, COUNT(*) AS matched FROM review_queue
),
total AS (
    SELECT COUNT(*) AS total_payments FROM raw_payments
)
SELECT
    sc.stage,
    sc.matched                                              AS record_count,
    ROUND(sc.matched / t.total_payments * 100, 1) || '%'   AS pct_of_total
FROM stage_counts sc
CROSS JOIN total t
ORDER BY
    CASE sc.stage
        WHEN 'Stage 1: Normalized Match' THEN 1
        WHEN 'Stage 2: Cortex Search'    THEN 2
        WHEN 'Stage 3: Jaro-Winkler'     THEN 3
        WHEN 'Stage 4: AI_COMPLETE'      THEN 4
        WHEN 'Review Queue'              THEN 5
    END;


-- ===========================================================================
-- SECTION 6: ACCURACY EVALUATION
-- ===========================================================================
-- 
-- Using ground truth columns (_true_card_id, _true_bucket) to measure
-- how well each stage performed.
-- ===========================================================================

-- ---------------------------------------------------------------------------
-- 6.1  Overall precision: Of all matched records, how many matched correctly?
-- ---------------------------------------------------------------------------
SELECT
    COUNT(*) AS total_matched,
    COUNT_IF(f.card_id = rp._true_card_id) AS correct_matches,
    COUNT_IF(f.card_id != rp._true_card_id AND rp._true_card_id IS NOT NULL) AS incorrect_matches,
    COUNT_IF(rp._true_card_id IS NULL) AS matched_unknowns,
    ROUND(correct_matches / NULLIF(total_matched, 0) * 100, 2) AS overall_precision_pct
FROM final_matched_payments f
JOIN raw_payments rp ON f.payment_id = rp.payment_id;


-- ---------------------------------------------------------------------------
-- 6.2  Per-stage precision
-- ---------------------------------------------------------------------------

-- Stage 1 precision
SELECT
    'Stage 1: Normalized Match' AS stage,
    COUNT(*) AS total_matched,
    COUNT_IF(s.card_id = rp._true_card_id) AS correct,
    COUNT_IF(s.card_id != rp._true_card_id AND rp._true_card_id IS NOT NULL) AS incorrect,
    ROUND(correct / NULLIF(total_matched, 0) * 100, 2) AS precision_pct
FROM stage1_string_match s
JOIN raw_payments rp ON s.payment_id = rp.payment_id;

-- Stage 2 precision (Cortex Search)
SELECT
    'Stage 2: Cortex Search' AS stage,
    COUNT(*) AS total_matched,
    COUNT_IF(s.card_id = rp._true_card_id) AS correct,
    COUNT_IF(s.card_id != rp._true_card_id AND rp._true_card_id IS NOT NULL) AS incorrect,
    ROUND(correct / NULLIF(total_matched, 0) * 100, 2) AS precision_pct
FROM stage2_cortex_search s
JOIN raw_payments rp ON s.payment_id = rp.payment_id;

-- Stage 3 precision (Jaro-Winkler)
SELECT
    'Stage 3: Jaro-Winkler' AS stage,
    COUNT(*) AS total_matched,
    COUNT_IF(s.card_id = rp._true_card_id) AS correct,
    COUNT_IF(s.card_id != rp._true_card_id AND rp._true_card_id IS NOT NULL) AS incorrect,
    ROUND(correct / NULLIF(total_matched, 0) * 100, 2) AS precision_pct
FROM stage3_jaro_winkler s
JOIN raw_payments rp ON s.payment_id = rp.payment_id;

-- Stage 4 precision (AI_COMPLETE — confident matches only)
SELECT
    'Stage 4: AI_COMPLETE' AS stage,
    COUNT(*) AS total_matched,
    COUNT_IF(s.card_id = rp._true_card_id) AS correct,
    COUNT_IF(s.card_id != rp._true_card_id AND rp._true_card_id IS NOT NULL) AS incorrect,
    COUNT_IF(rp._true_card_id IS NULL) AS matched_unknowns,
    ROUND(COUNT_IF(s.card_id = rp._true_card_id) / NULLIF(COUNT(*), 0) * 100, 2) AS precision_pct
FROM stage4_ai_complete s
JOIN raw_payments rp ON s.payment_id = rp.payment_id
WHERE s.is_unknown = FALSE
  AND s.confidence >= 0.7;


-- ---------------------------------------------------------------------------
-- 6.3  Verification: check for any payments not accounted for
-- ---------------------------------------------------------------------------
SELECT
    (SELECT COUNT(*) FROM raw_payments)             AS total_payments,
    (SELECT COUNT(*) FROM final_matched_payments)   AS matched_payments,
    (SELECT COUNT(*) FROM review_queue)             AS in_review,
    total_payments - matched_payments - in_review   AS unaccounted,
    CASE
        WHEN total_payments - matched_payments - in_review = 0
            THEN 'ALL PAYMENTS ACCOUNTED FOR'
        ELSE 'WARNING: ' || unaccounted || ' payments missing from pipeline'
    END AS status;


-- ===========================================================================
-- END OF DEMO SCRIPT
-- ===========================================================================
