{{
    config(
        materialized="view",
        on_schema_change="append_new_columns"
    )
}}
WITH tran_dep_join_passes AS (
    SELECT
        tran.*,
        dep.payment_advice_deposit_ca_sk,
        dep.payment_ref_number AS payment_ref_number_dep,
        dep.processing_date AS processing_day_dep,
        CASE
            WHEN tran.deposit_category = 'Settled by Others'
                AND tran.merchant_number = dep.merchant_number
                AND tran.batch_key = dep.batch_key
                AND tran.processing_date = dep.processing_date
                AND card_scheme_total_deposit_amount = deposit_gross_amount
                AND SUBSTR(dep.payment_ref_number, 9, 1) = 'X' THEN '1'
            WHEN tran.merchant_number = dep.merchant_number
                AND tran.batch_key = dep.batch_key
                AND tran.processing_date = dep.processing_date
                AND tran.card_scheme_total_deposit_amount = dep.deposit_gross_amount THEN '2'
            WHEN tran.merchant_number = dep.merchant_number
                AND tran.batch_key = dep.batch_key
                AND tran.processing_date = dep.processing_date
                AND tran.batch_total_deposit_net_amount = dep.deposit_gross_amount THEN '3'
            WHEN tran.merchant_number = dep.merchant_number
                AND tran.batch_key = dep.batch_key
                AND tran.processing_date = dep.processing_date THEN '4'
            WHEN tran.merchant_number = dep.merchant_number
                AND tran.batch_key = dep.batch_key
                AND (
                    tran.card_scheme_total_deposit_amount = dep.deposit_gross_amount
                    OR tran.batch_total_deposit_net_amount = dep.deposit_gross_amount
                ) THEN '5'
            ELSE '10'
        END AS joinind_joindate
    FROM
        (
            SELECT
                tran.*,
				stca_pi.purchase_identifier,
                ct.card_scheme AS card_scheme,
                SUM(IFNULL(tran.settlement_currency_amount, 0)) OVER (
                    PARTITION BY tran.merchant_number, tran.processing_date, tran.batch_key, ct.card_scheme
                ) AS card_scheme_total_deposit_amount,
                SUM(IFNULL(tran.settlement_currency_amount, 0)) OVER (
                    PARTITION BY tran.merchant_number, tran.processing_date, tran.batch_key
                ) AS batch_total_deposit_net_amount
            FROM {{ source('gmas.conformed', 'payment_advice_transaction_ca') }} tran
            LEFT JOIN {{ source('gmas.conformed', 'dim_card_type') }} ct
                ON tran.card_type = ct.card_type
            LEFT JOIN (
                SELECT
                  sf.value:source_sk::VARCHAR AS source_sk,
                  stca.purchase_identifier
                FROM
                   (
                   SELECT
                      purchase_identifier,
                      source_key_array,
                      etlbatchid
                   FROM
                      gmas.conformed.settled_transaction_detail_ca
                   WHERE
                      purchase_identifier IS NOT NULL
                      AND etl_batch_date >= DATEADD(MONTH, -1, CURRENT_DATE())
                    ) stca,
           LATERAL FLATTEN(input => stca.source_key_array) sf QUALIFY ROW_NUMBER() OVER (
               PARTITION BY sf.value:source_sk::VARCHAR
           ORDER BY
               stca.etlbatchid DESC
           ) = 1
            ) stca_pi
                ON tran.payment_advice_transaction_ca_sk = stca_pi.source_sk
            WHERE tran.etl_batch_date >= DATEADD(day, -7, CURRENT_DATE())
			AND tran.card_type <> '90'

        ) tran
        LEFT JOIN (
    SELECT payment_advice_deposit_ca_sk, merchant_number, batch_key,
           processing_date, deposit_gross_amount, payment_ref_number FROM {{ source('gmas.conformed', 'payment_advice_deposit_ca') }}
    WHERE processing_date >= DATEADD(month, -1, CURRENT_DATE())
) dep
    ON tran.merchant_number = dep.merchant_number
    AND tran.batch_key = dep.batch_key
),

tran_dep_join AS (
    SELECT * FROM (
        SELECT DISTINCT
            * EXCLUDE (min_eht_joinind, min_dep_joinind, ranks)
        FROM
            (
                SELECT
                    *,
                    MIN(ranks) OVER (PARTITION BY payment_advice_transaction_ca_sk) AS min_eht_joinind,
                    MIN(ranks) OVER (PARTITION BY payment_advice_deposit_ca_sk) AS min_dep_joinind
                FROM
                    (
                        SELECT
                            * EXCLUDE (joinind_joindate),
                            CAST(joinind_joindate AS INTEGER) AS ranks
                        FROM tran_dep_join_passes
                    )
            )
        WHERE ranks = min_eht_joinind
            AND ranks = min_dep_joinind
    )
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY payment_advice_transaction_ca_sk, merchant_number, batch_key
        ORDER BY processing_date DESC
    ) = 1
),

tran_dep_pay_join AS (
    SELECT
        tran_dep.*,
        pay.payment_advice_pay_ca_sk AS payment_advice_pay_ca_sk,
        tran_dep.payment_advice_transaction_ca_sk AS payment_advice_transaction_ca_sk_tran,
        tran_dep.global_tran_id AS global_tran_id_tran,
        tran_dep.global_tran_id_source AS global_tran_id_source_tran,
        pay.payment_reference_number AS payment_reference_number_pay,
        CONCAT(IFF(COALESCE(TRIM(tran_dep.reversal_flag), '') = 'Y', 'Reversal', ''), '|') AS additional_information_tran,
        tran_dep.reversal_flag AS reversal_flag_tran,
        pay.payment_reference_number_suf AS payment_reference_number_suf_pay,
        pay.payment_amount AS payment_amount_pay,
        pay.alpha_currency_code AS alpha_currency_code_pay,
        tran_dep.batch_key AS batch_key_tran
    FROM tran_dep_join tran_dep
        LEFT JOIN (
        SELECT hierarchy, merchant_number_int, processing_date,payment_reference_number, payment_reference_number_suf, payment_advice_pay_ca_sk, payment_amount, alpha_currency_code
        FROM {{ source('gmas.conformed', 'payment_advice_pay_ca') }}
		WHERE processing_date >= DATEADD(month, -1, CURRENT_DATE())
		QUALIFY ROW_NUMBER() OVER (
            PARTITION BY hierarchy, merchant_number_int, processing_date, payment_reference_number
            ORDER BY payment_reference_number_suf DESC
        ) = 1
    ) pay
        ON pay.hierarchy = tran_dep.hierarchy
        AND pay.payment_reference_number = tran_dep.payment_ref_number_dep
        AND ((pay.merchant_number_int = 0 OR pay.merchant_number_int = tran_dep.merchant_number_int)
             AND pay.processing_date = tran_dep.processing_day_dep)
),

stg_data AS (
    SELECT
        payment_advice_transaction_ca_sk_tran,
        payment_advice_deposit_ca_sk,
        payment_advice_pay_ca_sk,
        global_tran_id_tran,
        global_tran_id_source_tran,
        hierarchy AS hierarchy_tran,
        corporate AS corporate_tran,
        region AS region_tran,
        principal AS principal_tran,
        associate AS associate_tran,
        chain AS chain_tran,
        merchant_number AS merchant_number_tran,
        merchant_number_int AS merchant_number_int_tran,
        merchant_dba_name AS merchant_dba_name_tran,
        batch_key AS batch_key_tran,
        item_ref_number AS item_ref_number_tran,
        processing_date AS processing_date_tran,
        IFNULL(settlement_currency_amount, 0.00) AS settlement_currency_amount_tran,
        settle_alpha_currency_code AS settle_alpha_currency_code_tran,
        transaction_type AS transaction_type_tran,
        original_currency_amount AS original_currency_amount_tran,
        original_currency_code AS original_currency_code_tran,
        IFNULL(original_currency_tax, 0) AS original_currency_tax_tran,
        card_type AS card_type_tran,
		purchase_identifier AS purchase_identifier_tran,
        payment_reference_number_pay,
        payment_reference_number_suf_pay,
        IFNULL(payment_amount_pay, 0) AS payment_amount_pay,
        alpha_currency_code_pay,
        reversal_flag_tran,
        additional_information_tran
    FROM tran_dep_pay_join
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY payment_advice_transaction_ca_sk_tran
            ORDER BY payment_advice_pay_ca_sk ASC
        ) = 1
)
SELECT * FROM stg_data
