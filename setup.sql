-- ===========================================================================
-- FUZZY MATCHING CREDIT CARD DEMO — SETUP
-- ===========================================================================
-- 
-- This script creates infrastructure and generates 1,000 synthetic payment
-- records with ground truth labels for benchmarking a fuzzy matching pipeline.
--
-- Pipeline stages:
--   Stage 1: Normalized Exact Match
--   Stage 2: Jaro-Winkler Similarity (cross-join)
--   Stage 3: AI_COMPLETE (LLM-based matching)
--
-- Ground truth columns (prefixed with _) allow accuracy measurement:
--   _true_card_id  — the golden card this record was derived from (NULL for unknowns)
--   _true_bucket   — A/B/C/D indicating which pipeline stage SHOULD catch it
--   _variant_id    — which transformation was applied (for error analysis)
--
-- Prerequisites:
--   - A Snowflake account with Cortex AI features enabled
--   - SYSADMIN or equivalent privileges
--
-- ===========================================================================


-- ===========================================================================
-- SECTION 1: INFRASTRUCTURE
-- ===========================================================================

USE ROLE SYSADMIN;

CREATE OR REPLACE DATABASE FUZZY_MATCHING_DEMO;
CREATE OR REPLACE SCHEMA FUZZY_MATCHING_DEMO.PUBLIC;

CREATE OR REPLACE WAREHOUSE FUZZY_MATCHING_WH
    WAREHOUSE_SIZE = 'XSMALL'
    AUTO_SUSPEND   = 60
    AUTO_RESUME    = TRUE;

USE WAREHOUSE FUZZY_MATCHING_WH;
USE DATABASE FUZZY_MATCHING_DEMO;
USE SCHEMA PUBLIC;


-- ===========================================================================
-- SECTION 2: GOLDEN CARDS TABLE (~120 canonical card products)
-- ===========================================================================

CREATE OR REPLACE TABLE golden_cards (
    card_id            INT,
    canonical_card_name VARCHAR,
    card_network       VARCHAR,
    card_tier          VARCHAR
);

INSERT INTO golden_cards (card_id, canonical_card_name, card_network, card_tier)
WITH card_data AS (
    SELECT
        f.index + 1 AS card_id,
        SPLIT_PART(f.value::VARCHAR, '|', 1) AS canonical_card_name,
        SPLIT_PART(f.value::VARCHAR, '|', 2) AS card_network,
        SPLIT_PART(f.value::VARCHAR, '|', 3) AS card_tier
    FROM TABLE(FLATTEN(input => ARRAY_CONSTRUCT(
        -- ===== VISA (~25) =====
        'Visa Classic|VISA|BASIC',
        'Visa Gold|VISA|GOLD',
        'Visa Platinum|VISA|PLATINUM',
        'Visa Signature|VISA|PREMIUM',
        'Visa Infinite|VISA|PREMIUM',
        'Visa Electron|VISA|BASIC',
        'Visa Debit|VISA|BASIC',
        'Visa Business|VISA|BUSINESS',
        'Visa Corporate|VISA|CORPORATE',
        'Visa Purchasing|VISA|CORPORATE',
        'Visa Commercial|VISA|BUSINESS',
        'Visa Prepaid|VISA|PREPAID',
        'Visa Gift Card|VISA|PREPAID',
        'Visa Checkout|VISA|BASIC',
        'Visa Signature Preferred|VISA|PREMIUM',
        'Visa Traditional|VISA|BASIC',
        'Visa Rewards|VISA|REWARDS',
        'Visa Secured|VISA|SECURED',
        'Visa Student|VISA|STUDENT',
        'Visa Virtual|VISA|BASIC',
        'Visa Titanium|VISA|PLATINUM',
        'Visa Classic Business|VISA|BUSINESS',
        'Visa Infinite Privilege|VISA|PREMIUM',
        'Visa Signature Business|VISA|BUSINESS',
        'Visa Platinum Business|VISA|BUSINESS',
        -- ===== MASTERCARD (~25) =====
        'Mastercard Standard|MASTERCARD|BASIC',
        'Mastercard Gold|MASTERCARD|GOLD',
        'Mastercard Platinum|MASTERCARD|PLATINUM',
        'Mastercard World|MASTERCARD|PREMIUM',
        'Mastercard World Elite|MASTERCARD|PREMIUM',
        'Mastercard Business|MASTERCARD|BUSINESS',
        'Mastercard Corporate|MASTERCARD|CORPORATE',
        'Mastercard Debit|MASTERCARD|BASIC',
        'Mastercard Prepaid|MASTERCARD|PREPAID',
        'Mastercard Electronic|MASTERCARD|BASIC',
        'Mastercard Enhanced|MASTERCARD|REWARDS',
        'Mastercard Titanium|MASTERCARD|PLATINUM',
        'Mastercard Black|MASTERCARD|PREMIUM',
        'Mastercard Rewards|MASTERCARD|REWARDS',
        'Mastercard Secured|MASTERCARD|SECURED',
        'Mastercard Student|MASTERCARD|STUDENT',
        'Mastercard Commercial|MASTERCARD|CORPORATE',
        'Mastercard Virtual|MASTERCARD|BASIC',
        'Mastercard Professional|MASTERCARD|BUSINESS',
        'Mastercard Platinum Business|MASTERCARD|BUSINESS',
        'Mastercard World Business|MASTERCARD|BUSINESS',
        'Mastercard Debit Gold|MASTERCARD|GOLD',
        'Mastercard Debit Platinum|MASTERCARD|PLATINUM',
        'Mastercard Unembossed|MASTERCARD|BASIC',
        'Mastercard Cirrus|MASTERCARD|BASIC',
        -- ===== AMERICAN EXPRESS (~20) =====
        'American Express Green|AMEX|REWARDS',
        'American Express Gold|AMEX|GOLD',
        'American Express Platinum|AMEX|PLATINUM',
        'American Express Centurion|AMEX|PREMIUM',
        'American Express Blue|AMEX|BASIC',
        'American Express Blue Cash Everyday|AMEX|REWARDS',
        'American Express Blue Cash Preferred|AMEX|REWARDS',
        'American Express EveryDay|AMEX|REWARDS',
        'American Express EveryDay Preferred|AMEX|REWARDS',
        'American Express Hilton Honors|AMEX|REWARDS',
        'American Express Delta SkyMiles|AMEX|REWARDS',
        'American Express Business Gold|AMEX|BUSINESS',
        'American Express Business Platinum|AMEX|BUSINESS',
        'American Express Corporate|AMEX|CORPORATE',
        'American Express Prepaid|AMEX|PREPAID',
        'American Express Cobalt|AMEX|REWARDS',
        'American Express SimplyCash|AMEX|REWARDS',
        'American Express Aeroplan|AMEX|REWARDS',
        'American Express Marriott Bonvoy|AMEX|REWARDS',
        'American Express Delta SkyMiles Gold|AMEX|GOLD',
        -- ===== DISCOVER (~10) =====
        'Discover it Cash Back|DISCOVER|REWARDS',
        'Discover it Miles|DISCOVER|REWARDS',
        'Discover it Chrome|DISCOVER|REWARDS',
        'Discover it Student Cash Back|DISCOVER|STUDENT',
        'Discover it Student Chrome|DISCOVER|STUDENT',
        'Discover it Secured|DISCOVER|SECURED',
        'Discover it Business|DISCOVER|BUSINESS',
        'Discover More|DISCOVER|REWARDS',
        'Discover Cashback Debit|DISCOVER|BASIC',
        'Discover it Balance Transfer|DISCOVER|BASIC',
        -- ===== CO-BRANDED / ISSUER-SPECIFIC (~40) =====
        'Chase Sapphire Preferred|CHASE|PREMIUM',
        'Chase Sapphire Reserve|CHASE|PREMIUM',
        'Chase Freedom Unlimited|CHASE|REWARDS',
        'Chase Freedom Flex|CHASE|REWARDS',
        'Chase Ink Business Preferred|CHASE|BUSINESS',
        'Chase Ink Business Cash|CHASE|BUSINESS',
        'Chase Ink Business Unlimited|CHASE|BUSINESS',
        'Capital One Venture|CAPITAL ONE|REWARDS',
        'Capital One Venture X|CAPITAL ONE|PREMIUM',
        'Capital One Quicksilver|CAPITAL ONE|REWARDS',
        'Capital One SavorOne|CAPITAL ONE|REWARDS',
        'Capital One Spark Business|CAPITAL ONE|BUSINESS',
        'Citi Double Cash|CITI|REWARDS',
        'Citi Premier|CITI|PREMIUM',
        'Citi Custom Cash|CITI|REWARDS',
        'Citi Rewards+|CITI|REWARDS',
        'Citi Costco Anywhere|CITI|REWARDS',
        'Bank of America Customized Cash Rewards|BANK OF AMERICA|REWARDS',
        'Bank of America Travel Rewards|BANK OF AMERICA|REWARDS',
        'Bank of America Premium Rewards|BANK OF AMERICA|PREMIUM',
        'Bank of America Unlimited Cash Rewards|BANK OF AMERICA|REWARDS',
        'Wells Fargo Active Cash|WELLS FARGO|REWARDS',
        'Wells Fargo Autograph|WELLS FARGO|REWARDS',
        'Wells Fargo Reflect|WELLS FARGO|BASIC',
        'US Bank Altitude Go|US BANK|REWARDS',
        'US Bank Altitude Reserve|US BANK|PREMIUM',
        'US Bank Cash+|US BANK|REWARDS',
        'Barclays AAdvantage Aviator Red|BARCLAYS|REWARDS',
        'Barclays JetBlue Plus|BARCLAYS|REWARDS',
        'Barclays Wyndham Rewards|BARCLAYS|REWARDS',
        'HSBC Premier World Elite|HSBC|PREMIUM',
        'HSBC Cash Rewards|HSBC|REWARDS',
        'Synchrony Store Card|SYNCHRONY|BASIC',
        'Synchrony Store Card Plus|SYNCHRONY|REWARDS',
        'Capital One Platinum|CAPITAL ONE|PLATINUM',
        'Capital One Secured|CAPITAL ONE|SECURED',
        'Chase Amazon Prime Visa|CHASE|REWARDS',
        'Chase United Explorer|CHASE|REWARDS',
        'Chase Southwest Rapid Rewards|CHASE|REWARDS',
        'Citi AAdvantage Platinum Select|CITI|REWARDS'
    ))) AS f
)
SELECT card_id, canonical_card_name, card_network, card_tier
FROM card_data;

-- Verify golden cards
SELECT card_network, COUNT(*) AS cnt
FROM golden_cards
GROUP BY card_network
ORDER BY card_network;


-- ===========================================================================
-- SECTION 3: RAW PAYMENTS — 1,000 ROWS WITH GROUND TRUTH
-- ===========================================================================
-- 
-- INTENTIONAL BUCKETING STRATEGY
-- --------------------------------
-- Records are deterministically assigned to buckets based on MOD(rn, 100)
-- so that records naturally fall through the pipeline funnel:
--
--   Bucket A (~530 / ~53%): Caught by Stage 1 (exact match after normalization)
--       Transformations: ALL CAPS, lowercase, extra whitespace, abbreviation
--       expansion (AMEX→AMERICAN EXPRESS, MC→MASTERCARD, DISC→DISCOVER),
--       filler word stripping (CREDIT CARD, CREDIT, CARD).
--
--   Bucket B (~280 / ~28%): Caught by Stage 2 (Jaro-Winkler)
--       Transformations: partial names, minor typos, word reordering,
--       informal short names, slang/colloquial, mixed abbreviations.
--
--   Bucket C (~120 / ~12%): Caught by Stage 3 (AI_COMPLETE)
--       Transformations: heavy abbreviations (CSP, CSR, CFU, BCE, BCP),
--       combined typo + abbreviation, very informal descriptions,
--       completely mangled strings, wrong name associations.
--
--   Bucket D (~70 / ~7%): Review Queue (genuinely unknown cards)
--       ~20 distinct truly ambiguous entries that repeat with variations.
--
-- GROUND TRUTH COLUMNS:
--   _true_card_id  — the golden card_id this record was derived from (NULL for D)
--   _true_bucket   — A/B/C/D, indicates which stage should resolve this
--   _variant_id    — which transformation variant (0-12) was applied
-- ===========================================================================

CREATE OR REPLACE TABLE raw_payments (
    payment_id      INT AUTOINCREMENT START 1 INCREMENT 1,
    card_name       VARCHAR,
    amount          DECIMAL(10,2),
    payment_date    DATE,
    merchant_name   VARCHAR,
    transaction_ref VARCHAR,
    -- Ground truth columns for evaluation
    _true_card_id   INT,
    _true_bucket    CHAR(1),
    _variant_id     INT
);

INSERT INTO raw_payments (card_name, amount, payment_date, merchant_name, transaction_ref, _true_card_id, _true_bucket, _variant_id)
WITH
-- Number generator: 1,000 rows
seq AS (
    SELECT ROW_NUMBER() OVER (ORDER BY SEQ4()) AS rn
    FROM TABLE(GENERATOR(ROWCOUNT => 1000))
),
-- Merchant name pool (~50 merchants)
merchants AS (
    SELECT f.value::VARCHAR AS merchant_name, f.index AS midx
    FROM TABLE(FLATTEN(input => ARRAY_CONSTRUCT(
        'Amazon.com','Walmart','Target','Uber','Starbucks','Delta Airlines',
        'Hilton Hotels','Netflix','Spotify','Shell Gas','Costco Wholesale',
        'Home Depot','Best Buy','Whole Foods','Trader Joes','CVS Pharmacy',
        'Walgreens','McDonalds','Chipotle','DoorDash','Grubhub','Lyft',
        'Southwest Airlines','United Airlines','Marriott Hotels','Airbnb',
        'Apple Store','Google Play','Microsoft Store','Adobe','Zoom',
        'AT&T Wireless','Verizon','T-Mobile','Comcast','Hulu','Disney+',
        'Nordstrom','Macys','Gap','Nike','Adidas','Sephora','Ulta Beauty',
        'Kroger','Safeway','Publix','Aldi','Lowes','Petco'
    ))) AS f
),
-- Assign each row to a bucket and pick a golden card
base AS (
    SELECT
        s.rn,
        g.canonical_card_name AS source_name,
        g.card_network        AS source_network,
        g.card_tier           AS source_tier,
        g.card_id             AS source_card_id,
        CASE
            WHEN MOD(s.rn, 100) < 53 THEN 'A'   -- exact match after normalization
            WHEN MOD(s.rn, 100) < 81 THEN 'B'   -- jaro-winkler
            WHEN MOD(s.rn, 100) < 93 THEN 'C'   -- AI complete
            ELSE 'D'                              -- unknown cards (review queue)
        END AS bucket,
        -- Sub-selector for variety within each bucket (0-12)
        ABS(MOD(HASH(s.rn, 'variant'), 13)) AS variant_id,
        -- Secondary randomizer (0-4)
        ABS(MOD(HASH(s.rn, 'secondary'), 5)) AS variant2_id,
        -- Random amount: $1 to $5,000
        ROUND(ABS(MOD(HASH(s.rn, 'amount'), 500000)) / 100.0 + 1.00, 2) AS amount,
        -- Random date in last 12 months
        DATEADD('day', -ABS(MOD(HASH(s.rn, 'date'), 366)), CURRENT_DATE()) AS payment_date,
        -- Random merchant
        m.merchant_name,
        -- UUID-like transaction reference
        UUID_STRING() AS transaction_ref
    FROM seq s
    JOIN golden_cards g
        ON g.card_id = ABS(MOD(HASH(s.rn, 'pick'), (SELECT COUNT(*) FROM golden_cards))) + 1
    JOIN merchants m
        ON m.midx = ABS(MOD(HASH(s.rn, 'merchant'), (SELECT COUNT(*) FROM merchants)))
),

-- -----------------------------------------------------------------------
-- BUCKET A: Normalization-fixable transforms (~53%)
-- These will be caught by Stage 1's normalized exact match.
-- -----------------------------------------------------------------------
bucket_a AS (
    SELECT
        rn,
        CASE variant_id
            -- 0: ALL CAPS
            WHEN 0 THEN UPPER(source_name)
            -- 1: all lowercase
            WHEN 1 THEN LOWER(source_name)
            -- 2: Extra whitespace between words
            WHEN 2 THEN REPLACE(source_name, ' ', '   ')
            -- 3: Leading + trailing whitespace
            WHEN 3 THEN '   ' || source_name || '   '
            -- 4: AMEX abbreviation
            WHEN 4 THEN
                CASE
                    WHEN source_network = 'AMEX'
                        THEN REPLACE(source_name, 'American Express', 'Amex')
                    ELSE UPPER(source_name)
                END
            -- 5: MC abbreviation
            WHEN 5 THEN
                CASE
                    WHEN source_network = 'MASTERCARD'
                        THEN REPLACE(source_name, 'Mastercard', 'MC')
                    ELSE LOWER(source_name)
                END
            -- 6: DISC abbreviation
            WHEN 6 THEN
                CASE
                    WHEN source_network = 'DISCOVER'
                        THEN REPLACE(source_name, 'Discover', 'Disc')
                    ELSE REPLACE(source_name, ' ', '  ')
                END
            -- 7: Append "Card" filler
            WHEN 7 THEN source_name || ' Card'
            -- 8: Append "Credit Card" filler
            WHEN 8 THEN source_name || ' Credit Card'
            -- 9: lowercase + "credit card" suffix
            WHEN 9 THEN LOWER(source_name) || ' credit card'
            -- 10: AMEX abbrev + "card" + leading whitespace
            WHEN 10 THEN
                CASE
                    WHEN source_network = 'AMEX'
                        THEN '  Amex ' || REPLACE(source_name, 'American Express ', '') || ' Card  '
                    ELSE '  ' || UPPER(source_name) || ' CARD  '
                END
            -- 11: MC abbrev + extra whitespace
            WHEN 11 THEN
                CASE
                    WHEN source_network = 'MASTERCARD'
                        THEN 'MC  ' || REPLACE(source_name, 'Mastercard ', '')
                    ELSE UPPER(REPLACE(source_name, ' ', '  '))
                END
            -- 12: Mixed case + period punctuation
            WHEN 12 THEN INITCAP(LOWER(source_name)) || '.'
            ELSE UPPER(source_name)
        END AS dirty_name,
        source_card_id,
        variant_id,
        amount, payment_date, merchant_name, transaction_ref
    FROM base
    WHERE bucket = 'A'
),

-- -----------------------------------------------------------------------
-- BUCKET B: Jaro-Winkler-catchable transforms (~28%)
-- Normalization won't fix these but string similarity will.
-- -----------------------------------------------------------------------
bucket_b AS (
    SELECT
        rn,
        CASE variant_id
            -- 0: Partial name — drop last word
            WHEN 0 THEN TRIM(REGEXP_REPLACE(source_name, '\\s+\\S+$', ''))
            -- 1: Minor typo — swap two adjacent letters
            WHEN 1 THEN
                CASE
                    WHEN LENGTH(source_name) > 5
                        THEN LEFT(source_name, 2)
                             || SUBSTR(source_name, 4, 1)
                             || SUBSTR(source_name, 3, 1)
                             || SUBSTR(source_name, 5)
                    ELSE source_name
                END
            -- 2: Word reordering — "Platinum Visa", "Gold Amex"
            WHEN 2 THEN
                CASE
                    WHEN ARRAY_SIZE(SPLIT(source_name, ' ')) >= 2
                        THEN SPLIT_PART(source_name, ' ', 2) || ' ' || SPLIT_PART(source_name, ' ', 1)
                    ELSE source_name
                END
            -- 3: Informal short name — just the product name, no issuer
            WHEN 3 THEN
                CASE
                    WHEN source_network = 'CHASE' THEN REPLACE(REPLACE(source_name, 'Chase ', ''), 'Chase', '')
                    WHEN source_network = 'CAPITAL ONE' THEN REPLACE(source_name, 'Capital One ', '')
                    WHEN source_network = 'CITI' THEN REPLACE(source_name, 'Citi ', '')
                    WHEN source_network = 'AMEX' THEN REPLACE(source_name, 'American Express ', '')
                    ELSE TRIM(REGEXP_REPLACE(source_name, '\\s+\\S+$', ''))
                END
            -- 4: Slang/colloquial names
            WHEN 4 THEN
                CASE
                    WHEN source_name = 'American Express Centurion' THEN 'Black Card'
                    WHEN source_name = 'Citi Costco Anywhere' THEN 'Costco Card'
                    WHEN source_name = 'Chase Amazon Prime Visa' THEN 'Amazon Card'
                    WHEN source_name LIKE 'Discover it%' THEN 'Discover Card'
                    WHEN source_name LIKE '%Platinum%' THEN 'Platinum Card'
                    ELSE TRIM(REGEXP_REPLACE(source_name, '\\s+\\S+$', ''))
                END
            -- 5: Mixed abbreviation — "Cap One Venture", "BofA Cash Rewards"
            WHEN 5 THEN
                CASE
                    WHEN source_network = 'CAPITAL ONE' THEN REPLACE(source_name, 'Capital One', 'Cap One')
                    WHEN source_network = 'BANK OF AMERICA' THEN REPLACE(source_name, 'Bank of America', 'BofA')
                    WHEN source_network = 'WELLS FARGO' THEN REPLACE(source_name, 'Wells Fargo', 'WF')
                    WHEN source_network = 'US BANK' THEN REPLACE(source_name, 'US Bank', 'USB')
                    ELSE LOWER(source_name)
                END
            -- 6: Minor typo — double a letter
            WHEN 6 THEN
                CASE
                    WHEN LENGTH(source_name) > 4
                        THEN LEFT(source_name, 3)
                             || SUBSTR(source_name, 3, 1)
                             || SUBSTR(source_name, 4)
                    ELSE source_name
                END
            -- 7: Minor typo — drop one letter from middle
            WHEN 7 THEN
                CASE
                    WHEN LENGTH(source_name) > 5
                        THEN LEFT(source_name, 3) || SUBSTR(source_name, 5)
                    ELSE source_name
                END
            -- 8: Partial + lowercase — first two words only, lowercased
            WHEN 8 THEN LOWER(SPLIT_PART(source_name, ' ', 1) || ' ' || SPLIT_PART(source_name, ' ', 2))
            -- 9: "My [card]" prefix + partial name
            WHEN 9 THEN 'My ' || SPLIT_PART(source_name, ' ', 1) || ' ' || SPLIT_PART(source_name, ' ', 2)
            -- 10: Typo variants — "Platnum", "Wrold", "Saphire"
            WHEN 10 THEN
                REPLACE(REPLACE(REPLACE(REPLACE(
                    source_name,
                    'Platinum', 'Platnum'),
                    'World', 'Wrold'),
                    'Sapphire', 'Saphire'),
                    'Preferred', 'Prefered')
            -- 11: Missing spaces — "VisaPlatinum", "MastercardGold"
            WHEN 11 THEN REPLACE(source_name, ' ', '')
            -- 12: Append "card" + lowercase everything
            WHEN 12 THEN LOWER(source_name || ' card')
            ELSE source_name
        END AS dirty_name,
        source_card_id,
        variant_id,
        amount, payment_date, merchant_name, transaction_ref
    FROM base
    WHERE bucket = 'B'
),

-- -----------------------------------------------------------------------
-- BUCKET C: LLM-reasoning-required transforms (~12%)
-- These need AI_COMPLETE's reasoning to resolve.
-- -----------------------------------------------------------------------
bucket_c AS (
    SELECT
        rn,
        CASE variant_id
            -- 0: Heavy abbreviation — CSP, CSR, CFU, CFF, BCE, BCP
            WHEN 0 THEN
                CASE
                    WHEN source_name = 'Chase Sapphire Preferred' THEN 'CSP'
                    WHEN source_name = 'Chase Sapphire Reserve' THEN 'CSR'
                    WHEN source_name = 'Chase Freedom Unlimited' THEN 'CFU'
                    WHEN source_name = 'Chase Freedom Flex' THEN 'CFF'
                    WHEN source_name = 'American Express Blue Cash Everyday' THEN 'BCE'
                    WHEN source_name = 'American Express Blue Cash Preferred' THEN 'BCP'
                    WHEN source_name = 'Capital One Venture X' THEN 'VX'
                    WHEN source_name = 'Capital One Quicksilver' THEN 'QS'
                    ELSE UPPER(LEFT(SPLIT_PART(source_name, ' ', 1), 1)
                         || LEFT(SPLIT_PART(source_name, ' ', 2), 1)
                         || LEFT(SPLIT_PART(source_name, ' ', 3), 1))
                END
            -- 1: Combined typo + abbreviation
            WHEN 1 THEN
                CASE
                    WHEN source_network = 'CHASE'
                        THEN 'CHSE ' || UPPER(LEFT(SPLIT_PART(source_name, ' ', 2), 4))
                             || CASE WHEN ARRAY_SIZE(SPLIT(source_name, ' ')) >= 3
                                     THEN ' ' || UPPER(LEFT(SPLIT_PART(source_name, ' ', 3), 4))
                                     ELSE '' END
                    WHEN source_network = 'AMEX'
                        THEN 'AMEX ' || UPPER(LEFT(SPLIT_PART(source_name, ' ', 3), 4))
                             || CASE WHEN ARRAY_SIZE(SPLIT(source_name, ' ')) >= 4
                                     THEN ' ' || UPPER(LEFT(SPLIT_PART(source_name, ' ', 4), 4))
                                     ELSE '' END
                    ELSE UPPER(LEFT(source_name, 8))
                END
            -- 2: Very informal — "the metal Chase card", "my Costco credit card"
            WHEN 2 THEN
                CASE
                    WHEN source_name = 'Chase Sapphire Reserve' THEN 'the metal Chase card'
                    WHEN source_name = 'American Express Centurion' THEN 'the black metal card'
                    WHEN source_name = 'American Express Platinum' THEN 'the heavy metal Amex'
                    WHEN source_name = 'Citi Costco Anywhere' THEN 'my Costco credit card'
                    WHEN source_name = 'Chase Amazon Prime Visa' THEN 'that Amazon card'
                    WHEN source_name LIKE '%Blue%' THEN 'blue Amex card'
                    WHEN source_name LIKE '%Gold%' THEN 'the gold card'
                    ELSE 'my ' || LOWER(SPLIT_PART(source_name, ' ', 1)) || ' card'
                END
            -- 3: Completely mangled
            WHEN 3 THEN
                CASE
                    WHEN source_network = 'VISA'
                        THEN 'VSA' || UPPER(LEFT(REPLACE(SPLIT_PART(source_name, ' ', 2), 'a', ''), 4))
                    WHEN source_network = 'MASTERCARD'
                        THEN 'MSTRCRD ' || UPPER(LEFT(SPLIT_PART(source_name, ' ', 2), 3))
                    WHEN source_network = 'AMEX'
                        THEN 'AMX ' || UPPER(LEFT(SPLIT_PART(source_name, ' ', 3), 4))
                    WHEN source_network = 'DISCOVER'
                        THEN 'DSCVR ' || UPPER(LEFT(SPLIT_PART(source_name, ' ', 2), 3))
                    ELSE UPPER(LEFT(REPLACE(source_name, ' ', ''), 8))
                END
            -- 4: Wrong name associations
            WHEN 4 THEN
                CASE
                    WHEN source_name LIKE 'Chase Sapphire%' THEN 'Visa Sapphire ' || SPLIT_PART(source_name, ' ', 3)
                    WHEN source_name LIKE 'Capital One Venture%' THEN 'Mastercard Venture'
                    WHEN source_name LIKE 'Citi Double%' THEN 'Mastercard Double Cash'
                    WHEN source_name LIKE 'Chase Freedom%' THEN 'Visa Freedom ' || SPLIT_PART(source_name, ' ', 3)
                    ELSE source_name || ' (Visa)'
                END
            -- 5: Heavy abbreviation + lowercase
            WHEN 5 THEN
                LOWER(
                    LEFT(SPLIT_PART(source_name, ' ', 1), 3) || ' '
                    || LEFT(SPLIT_PART(source_name, ' ', 2), 3)
                    || CASE WHEN ARRAY_SIZE(SPLIT(source_name, ' ')) >= 3
                            THEN ' ' || LEFT(SPLIT_PART(source_name, ' ', 3), 3)
                            ELSE '' END
                )
            -- 6: Extra words + context
            WHEN 6 THEN
                CASE
                    WHEN source_network IN ('VISA','MASTERCARD','AMEX','DISCOVER')
                        THEN 'Company ' || source_name || ' from bank'
                    ELSE 'Employee ' || source_name || ' account'
                END
            -- 7: Phonetic / misspelling
            WHEN 7 THEN
                REPLACE(REPLACE(REPLACE(REPLACE(
                    source_name,
                    'ph', 'f'),
                    'Platinum', 'Platnim'),
                    'Express', 'Xpress'),
                    'Preferred', 'Prefferd')
            -- 8: Concatenated + UPPER — no spaces
            WHEN 8 THEN UPPER(REPLACE(source_name, ' ', ''))
            -- 9: Very short — first 3 chars of each word mashed
            WHEN 9 THEN
                UPPER(
                    LEFT(SPLIT_PART(source_name, ' ', 1), 3)
                    || LEFT(SPLIT_PART(source_name, ' ', 2), 3)
                    || LEFT(SPLIT_PART(source_name, ' ', 3), 3)
                )
            -- 10: "DBA" prefix + abbreviation
            WHEN 10 THEN 'DBA ' || UPPER(LEFT(source_name, 10)) || '...'
            -- 11: Reversed word order + abbreviation
            WHEN 11 THEN
                CASE
                    WHEN ARRAY_SIZE(SPLIT(source_name, ' ')) >= 3
                        THEN SPLIT_PART(source_name, ' ', 3) || ' ' || SPLIT_PART(source_name, ' ', 1)
                    WHEN ARRAY_SIZE(SPLIT(source_name, ' ')) >= 2
                        THEN UPPER(SPLIT_PART(source_name, ' ', 2)) || ' ' || LEFT(SPLIT_PART(source_name, ' ', 1), 2)
                    ELSE REVERSE(source_name)
                END
            -- 12: Mixed language / alternate
            WHEN 12 THEN
                CASE
                    WHEN source_network = 'VISA' THEN 'Tarjeta Visa ' || SPLIT_PART(source_name, ' ', 2)
                    WHEN source_network = 'MASTERCARD' THEN 'MC ' || SPLIT_PART(source_name, ' ', 2) || ' Karte'
                    ELSE source_name || ' #' || TO_VARCHAR(ABS(MOD(HASH(rn), 9999)))
                END
            ELSE source_name
        END AS dirty_name,
        source_card_id,
        variant_id,
        amount, payment_date, merchant_name, transaction_ref
    FROM base
    WHERE bucket = 'C'
),

-- -----------------------------------------------------------------------
-- BUCKET D: Genuinely unknown/ambiguous cards (~7%)
-- ~20 distinct entries, each appearing with slight variations.
-- -----------------------------------------------------------------------
new_cards_source AS (
    SELECT
        rn,
        CASE MOD(rn, 20)
            WHEN 0  THEN 'Store Credit Card'
            WHEN 1  THEN 'Corporate Card'
            WHEN 2  THEN 'Company Purchasing Card'
            WHEN 3  THEN 'Employee Expense Card'
            WHEN 4  THEN 'Virtual Card 4821'
            WHEN 5  THEN 'Prepaid Gift Card'
            WHEN 6  THEN 'Foreign Card - EUR'
            WHEN 7  THEN 'Debit Card'
            WHEN 8  THEN 'PayPal Credit'
            WHEN 9  THEN 'Affirm'
            WHEN 10 THEN 'Afterpay'
            WHEN 11 THEN 'Klarna'
            WHEN 12 THEN 'Apple Card'
            WHEN 13 THEN 'Google Pay Card'
            WHEN 14 THEN 'Unknown Card Type'
            WHEN 15 THEN 'MISC CREDIT'
            WHEN 16 THEN 'Other'
            WHEN 17 THEN 'N/A'
            WHEN 18 THEN 'Crypto.com Visa'
            ELSE         'Brex Corporate Card'
        END AS base_new_name,
        ABS(MOD(HASH(rn, 'newvar'), 5)) AS new_variant
    FROM base
    WHERE bucket = 'D'
),
bucket_d AS (
    SELECT
        ns.rn,
        CASE new_variant
            WHEN 0 THEN base_new_name
            WHEN 1 THEN UPPER(base_new_name)
            WHEN 2 THEN LOWER(base_new_name)
            WHEN 3 THEN INITCAP(base_new_name)
            WHEN 4 THEN '  ' || base_new_name || ' '
            ELSE base_new_name
        END AS dirty_name,
        NULL AS source_card_id,  -- no true card for unknowns
        ns.new_variant AS variant_id,
        b.amount, b.payment_date, b.merchant_name, b.transaction_ref
    FROM new_cards_source ns
    JOIN base b ON ns.rn = b.rn
),

-- -----------------------------------------------------------------------
-- Union all buckets
-- -----------------------------------------------------------------------
all_transformed AS (
    SELECT rn, dirty_name, source_card_id, 'A' AS bucket, variant_id, amount, payment_date, merchant_name, transaction_ref FROM bucket_a
    UNION ALL
    SELECT rn, dirty_name, source_card_id, 'B' AS bucket, variant_id, amount, payment_date, merchant_name, transaction_ref FROM bucket_b
    UNION ALL
    SELECT rn, dirty_name, source_card_id, 'C' AS bucket, variant_id, amount, payment_date, merchant_name, transaction_ref FROM bucket_c
    UNION ALL
    SELECT rn, dirty_name, source_card_id, 'D' AS bucket, variant_id, amount, payment_date, merchant_name, transaction_ref FROM bucket_d
)
SELECT
    dirty_name       AS card_name,
    amount,
    payment_date,
    merchant_name,
    transaction_ref,
    source_card_id   AS _true_card_id,
    bucket           AS _true_bucket,
    variant_id       AS _variant_id
FROM all_transformed
ORDER BY rn;


-- ===========================================================================
-- SANITY CHECKS
-- ===========================================================================

SELECT COUNT(*) AS total_payments FROM raw_payments;

SELECT _true_bucket, COUNT(*) AS cnt
FROM raw_payments
GROUP BY _true_bucket
ORDER BY _true_bucket;

SELECT * FROM raw_payments LIMIT 20;
