WITH stg AS (
    SELECT * FROM {{ ref('stg_settlement_detail_ca') }}
),

ca_mon AS (
    SELECT
        CAST(merchant_number AS STRING) AS merchant_nbr,
        batch_key,
        item_reference_number,
        capture_date,
        record_type AS record_typ,
        card_type AS card_type_mon,
        charge_type AS charge_type_mon,
        pi_fee_amount,
        discount_fee_amount,
        interchange_pi_amount,
        interchange_pct_amount,
        SUM(
            IFNULL(
                IFNULL(pi_fee_amount * -1, 0)
                + IFNULL(discount_fee_amount * -1, 0)
                + IFNULL(interchange_pi_amount * -1, 0)
                + IFNULL(interchange_pct_amount * -1, 0),
                0
            )
        ) OVER (
            PARTITION BY merchant_number, batch_key, item_reference_number, capture_date
        ) AS evt_fee_amt
    FROM {{ source('gmas.conformed', 'ca_monetary_surcharge_assessment_fee') }}
    WHERE capture_date >= DATEADD(day, -10, CURRENT_DATE())
),
	
ca_tran_t1 AS (
    SELECT DISTINCT
        exchange_rate,
        merchant,
        capture_date AS capture_date_t1,
        batch_key AS batch_key_t1,
        itm_reference_nbr
    FROM {{ source('gmas.conformed', 'ca_transaction_curr_conv_t1') }}
    WHERE capture_date >= DATEADD(day, -10, CURRENT_DATE())
),

ca_tran_t2 AS (
    SELECT DISTINCT
        fx_rate,
        merchant,
        capture_date AS capture_date_t2,
        batch_key AS batch_key_t2,
        itm_reference_nbr
    FROM {{ source('gmas.conformed', 'ca_transaction_curr_conv_t2') }}
    WHERE capture_date >= DATEADD(day, -10, CURRENT_DATE())
),

dim_card_tran AS (
    SELECT card_type, card_type_desc
    FROM {{ source('gmas.conformed', 'dim_card_type') }}
    WHERE IFNULL(current_ind, '') = '0'
),

mmchtsq AS (
    SELECT charge_type, charge_type_desc
    FROM {{ source('gmas.conformed', 'dim_charge_type') }}
    WHERE IFNULL(current_ind, '') = '0' AND corporate = '057'
),

hierarchy_master AS (
    SELECT DISTINCT merchant_number_int, geographical_region,
        level6_value, level5_value, level4_value, level3_value, level2_value
    FROM {{ source('common_utils.conformed', 'hierarchy_master') }}
    WHERE hierarchy_config_name = 'G-MAS'
),

query_base AS (
    SELECT DISTINCT
        stg.payment_advice_transaction_ca_sk_tran,
        stg.payment_advice_deposit_ca_sk,
        stg.payment_advice_pay_ca_sk,
        'Daily' AS record_type,
        stg.global_tran_id_tran AS global_tran_id,
        stg.global_tran_id_source_tran AS global_tran_id_source,
        hm.geographical_region AS geographical_region,
        stg.hierarchy_tran AS hierarchy,
        stg.corporate_tran AS corporate,
        stg.region_tran AS region,
        stg.principal_tran AS principal,
        stg.associate_tran AS associate,
        stg.chain_tran AS chain,
        stg.merchant_number_tran AS merchant_number,
        stg.merchant_number_int_tran AS merchant_number_int,
        stg.merchant_dba_name_tran AS merchant_name,
        stg.batch_key_tran AS batch_key,
        stg.item_ref_number_tran AS item_reference_number,
        stg.processing_date_tran AS capture_date,
        stg.settlement_currency_amount_tran AS event_charge_amount,
        stg.settle_alpha_currency_code_tran AS event_charge_currency,
        TRY_CAST(COALESCE(ca_tran_t1.exchange_rate, ca_tran_t2.fx_rate, '1') AS NUMBER(38, 9)) AS exchange_rate,
        CONCAT(IFNULL(stg.payment_reference_number_pay, ''), IFNULL(stg.payment_reference_number_suf_pay, '')) AS settlement_id,
        stg.payment_amount_pay AS settlement_amount,
        stg.alpha_currency_code_pay AS settlement_amount_currency,
		CASE
		    WHEN UPPER(stg.transaction_type_tran) = 'SALE' THEN 'capture'
		    ELSE LOWER(COALESCE(stg.transaction_type_tran, ''))
		END AS event_type,
        IFNULL(stg.original_currency_amount_tran, 0) AS presentment_amount,
        stg.original_currency_code_tran AS presentment_currency,
        stg.original_currency_tax_tran AS event_vat_amount,
        stg.original_currency_code_tran AS event_vat_currency,
        IFNULL(ca_mon.evt_fee_amt, 0) AS event_fee_amount,
        stg.settle_alpha_currency_code_tran AS event_fee_currency,
        IFNULL(ca_mon.pi_fee_amount, 0) * -1 AS pi_fee_amt,
        IFNULL(ca_mon.interchange_pi_amount, 0) * -1 AS interchange_pi_amt,
        IFNULL(ca_mon.discount_fee_amount, 0) * -1 AS discount_fee_amt,
        IFNULL(ca_mon.interchange_pct_amount, 0) * -1 AS interchange_pct_amt,
        stg.settle_alpha_currency_code_tran AS fee_currency_code,
        ca_mon.card_type_mon,
        ca_mon.charge_type_mon,
        COALESCE(mmchtsq.charge_type, 'UNKNOWN') AS charge_type,
        COALESCE(mmchtsq.charge_type_desc, 'UNKNOWN') AS charge_type_desc,
        ca_mon.record_typ,
        CONCAT(IFNULL(stg.card_type_tran, ''), ' - ', IFNULL(COALESCE(dim_card_tran.card_type_desc, 'UNKNOWN'), '')) AS fee_assessment,
		stg.purchase_identifier_tran AS purchase_identifier
    FROM stg
    LEFT JOIN ca_mon
        ON IFNULL(TRIM(stg.merchant_number_tran), '') = IFNULL(TRIM(ca_mon.merchant_nbr), '')
        AND (stg.processing_date_tran = ca_mon.capture_date
        OR stg.processing_date_tran = DATEADD(day, -1, ca_mon.capture_date)
        OR stg.processing_date_tran = DATEADD(day, 1, ca_mon.capture_date))
        AND IFNULL(TRIM(stg.batch_key_tran), '') = IFNULL(TRIM(ca_mon.batch_key), '')
        AND IFNULL(TRIM(stg.item_ref_number_tran), '') = IFNULL(TRIM(ca_mon.item_reference_number), '')
    LEFT JOIN ca_tran_t1
        ON IFNULL(TRIM(stg.merchant_number_tran), '') = IFNULL(LTRIM(ca_tran_t1.merchant, '0'), '')
        AND stg.processing_date_tran = ca_tran_t1.capture_date_t1
        AND IFNULL(stg.batch_key_tran, '') = IFNULL(TRIM(ca_tran_t1.batch_key_t1), '')
        AND IFNULL(TRIM(stg.item_ref_number_tran), '') = IFNULL(TRIM(ca_tran_t1.itm_reference_nbr), '')
    LEFT JOIN ca_tran_t2
        ON IFNULL(TRIM(stg.merchant_number_tran), '') = IFNULL(LTRIM(ca_tran_t2.merchant, '0'), '')
        AND stg.processing_date_tran = ca_tran_t2.capture_date_t2
        AND IFNULL(TRIM(stg.batch_key_tran), '') = IFNULL(TRIM(ca_tran_t2.batch_key_t2), '')
        AND IFNULL(TRIM(stg.item_ref_number_tran), '') = IFNULL(TRIM(ca_tran_t2.itm_reference_nbr), '')
    LEFT JOIN dim_card_tran
        ON IFNULL(TRIM(stg.card_type_tran), '') = IFNULL(TRIM(dim_card_tran.card_type), '')
    LEFT JOIN mmchtsq
        ON IFNULL(TRIM(ca_mon.charge_type_mon), '') = IFNULL(TRIM(mmchtsq.charge_type), '')
    LEFT JOIN hierarchy_master hm
        ON stg.merchant_number_int_tran = hm.merchant_number_int
        AND stg.corporate_tran = hm.level6_value
        AND stg.region_tran = hm.level5_value
        AND stg.principal_tran = hm.level4_value
        AND stg.associate_tran = hm.level3_value
        AND stg.chain_tran = hm.level2_value
),

fee_expanded AS (
    SELECT b.*, 'contract' AS fee_line
    FROM query_base b
    WHERE b.record_typ IN ('F1', 'F2')

    UNION ALL

    SELECT b.*, 'interchange' AS fee_line
    FROM query_base b
    WHERE b.record_typ IN ('F1', 'F2')

    UNION ALL

    SELECT b.*, 'assessment' AS fee_line
    FROM query_base b
    WHERE b.record_typ IN ('A1', 'A2')
),

int_data_raw AS (
    SELECT
        payment_advice_transaction_ca_sk_tran AS payment_advice_transaction_ca_sk,
        payment_advice_deposit_ca_sk,
        payment_advice_pay_ca_sk,
        record_type,
        global_tran_id,
        global_tran_id_source,
        geographical_region,
        hierarchy,
        corporate,
        region,
        principal,
        associate,
        chain,
        merchant_number,
        merchant_number_int,
        merchant_name,
        batch_key,
        item_reference_number,
        capture_date,
        event_charge_amount,
        event_charge_currency,
        exchange_rate,
        settlement_id,
        settlement_amount,
        settlement_amount_currency,
        event_type,
        presentment_amount,
        presentment_currency,
        event_vat_amount,
        event_vat_currency,
        event_fee_amount,
        event_fee_currency,

        CASE
            WHEN record_typ IN ('F1', 'F2') AND fee_line = 'contract' AND event_type IN ('capture', 'refund')
                THEN IFNULL(pi_fee_amt, 0)
            WHEN record_typ IN ('F1', 'F2') AND fee_line = 'interchange' AND event_type IN ('capture', 'refund')
                THEN IFNULL(interchange_pi_amt, 0)
            WHEN record_typ IN ('A1', 'A2') AND fee_line = 'assessment' AND event_type IN ('capture', 'refund')
                THEN (COALESCE(pi_fee_amt, 0) + COALESCE(interchange_pi_amt, 0))
            ELSE 0
        END AS fixed_fee_unit_fee,

        CASE
            WHEN record_typ IN ('F1', 'F2') AND fee_line = 'contract'
                THEN IFNULL(discount_fee_amt, 0)
            WHEN record_typ IN ('F1', 'F2') AND fee_line = 'interchange'
                THEN IFNULL(interchange_pct_amt, 0)
            WHEN record_typ IN ('A1', 'A2') AND fee_line = 'assessment'
                THEN (COALESCE(discount_fee_amt, 0) + COALESCE(interchange_pct_amt, 0))
            ELSE 0
        END AS face_value_pct_rate_fee,

        CASE
            WHEN record_typ IN ('F1', 'F2') AND fee_line = 'contract'
                THEN (CASE WHEN event_type IN ('capture', 'refund') THEN IFNULL(pi_fee_amt, 0) ELSE 0 END)
                    + IFNULL(discount_fee_amt, 0)
            WHEN record_typ IN ('F1', 'F2') AND fee_line = 'interchange'
                THEN (CASE WHEN event_type IN ('capture', 'refund') THEN IFNULL(interchange_pi_amt, 0) ELSE 0 END)
                    + IFNULL(interchange_pct_amt, 0)
            WHEN record_typ IN ('A1', 'A2') AND fee_line = 'assessment'
                THEN (CASE WHEN event_type IN ('capture', 'refund')
                        THEN (COALESCE(pi_fee_amt, 0) + COALESCE(interchange_pi_amt, 0))
                      ELSE 0 END)
                    + (COALESCE(discount_fee_amt, 0) + COALESCE(interchange_pct_amt, 0))
            ELSE 0
        END AS fee_amount,

        fee_currency_code,
        fee_assessment AS fee_assessment_source_scheme,
        charge_type AS interchange_qualification_code,
        charge_type_desc AS interchange_qualification_desc,

        CASE
            WHEN record_typ IN ('F1', 'F2') AND fee_line = 'contract' THEN 'contract'
            WHEN record_typ IN ('F1', 'F2') AND fee_line = 'interchange' THEN 'interchange'
            WHEN record_typ IN ('A1', 'A2') AND fee_line = 'assessment' THEN
                CASE
                    WHEN card_type_mon = '80' AND charge_type_mon = '153U' THEN 'contract'
                    ELSE 'scheme'
                END
            ELSE CAST(NULL AS VARCHAR)
        END AS fee_assessment_source,

        CASE
            WHEN record_typ IN ('F1', 'F2') AND fee_line IN ('contract', 'interchange') THEN event_type
            WHEN record_typ IN ('A1', 'A2') AND fee_line = 'assessment' THEN
                CASE
                    WHEN card_type_mon = '80' AND charge_type_mon = '153U' THEN 'fxMarkup'
                    ELSE event_type
                END
            ELSE NULL
        END AS fee_type,

        CASE
            WHEN record_typ IN ('F1', 'F2') AND fee_line = 'contract' THEN 'contract'
            WHEN record_typ IN ('F1', 'F2') AND fee_line = 'interchange' THEN 'interchange'
            WHEN record_typ IN ('A1', 'A2') AND fee_line = 'assessment' THEN
                CASE
                    WHEN card_type_mon = '80' AND charge_type_mon = '153U' THEN 'contract'
                    ELSE 'assessment'
                END
            ELSE CAST(NULL AS VARCHAR)
        END AS fee_subtype_category,

        CONCAT(charge_type, ' - ', charge_type_desc) AS fee_desc,
        record_typ,
		purchase_identifier

    FROM fee_expanded
),

int_data AS (
    SELECT * FROM int_data_raw
    WHERE fixed_fee_unit_fee <> 0 OR face_value_pct_rate_fee <> 0 OR fee_amount <> 0
)

SELECT * FROM int_data