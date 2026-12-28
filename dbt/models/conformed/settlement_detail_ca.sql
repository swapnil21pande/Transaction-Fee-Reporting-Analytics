{{ config(
    post_hook="SELECT SYSTEM$GET_ICEBERG_TABLE_INFORMATION('{{ this }}')"    
)}}

WITH target_data AS (
    SELECT
        UUID_STRING() AS ubc_settlement_detail_ca_sk,
        CAST(TO_CHAR(SYSDATE(), 'YYYYMMDDHH24MISSFF3') AS NUMBER(17,0)) AS etlbatchid,
        TO_DATE(SYSDATE()) AS etl_batch_date,
        SYSDATE()::TIMESTAMP_NTZ(6) AS create_date_time,
        SYSDATE()::TIMESTAMP_NTZ(6) AS update_date_time,
        {{ common_utils.generate_hex_checksum_value([
            'payment_advice_transaction_ca_sk',
            'payment_advice_deposit_ca_sk',
            'payment_advice_pay_ca_sk',
            'record_type',
            'global_tran_id',
            'global_tran_id_source',
            'geographical_region',
            'hierarchy',
            'corporate',
            'region',
            'principal',
            'associate',
            'chain',
            'merchant_number',
            'merchant_number_int',
            'merchant_name',
            'batch_key',
            'item_reference_number',
            'capture_date',
            'event_charge_amount',
            'event_charge_currency',
            'exchange_rate',
            'settlement_id',
            'settlement_amount',
            'settlement_amount_currency',
            'event_type',
            'presentment_amount',
            'presentment_currency',
            'event_vat_amount',
            'event_vat_currency',
            'event_fee_amount',
            'event_fee_currency',
            'fixed_fee_unit_fee',
            'face_value_pct_rate_fee',
            'fee_amount',
            'fee_currency_code',
            'fee_assessment_source_scheme',
            'interchange_qualification_code',
            'interchange_qualification_desc',
            'fee_assessment_source',
            'fee_type',
            'fee_subtype_category',
            'fee_desc',
            'record_typ',
            'purchase_identifier'
        ]) }} AS cdc_hash_key,
        payment_advice_transaction_ca_sk,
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
        TRY_CAST(event_charge_amount AS NUMBER(38, 9)) AS event_charge_amount,
        event_charge_currency,
        TRY_CAST(exchange_rate AS NUMBER(38, 9)) AS exchange_rate,
        settlement_id,
        TRY_CAST(settlement_amount AS NUMBER(38, 9)) AS settlement_amount,
        settlement_amount_currency,
        event_type,
        TRY_CAST(presentment_amount AS NUMBER(38, 9)) AS presentment_amount,
        presentment_currency,
        TRY_CAST(event_vat_amount AS NUMBER(38, 9)) AS event_vat_amount,
        event_vat_currency,
        TRY_CAST(event_fee_amount AS NUMBER(38, 9)) AS event_fee_amount,
        event_fee_currency,
        TRY_CAST(fixed_fee_unit_fee AS NUMBER(38, 9)) AS fixed_fee_unit_fee,
        TRY_CAST(face_value_pct_rate_fee AS NUMBER(38, 9)) AS face_value_pct_rate_fee,
        TRY_CAST(fee_amount AS NUMBER(38, 9)) AS fee_amount,
        fee_currency_code,
        fee_assessment_source_scheme,
        interchange_qualification_code,
        interchange_qualification_desc,
        fee_assessment_source,
        fee_type,
        fee_subtype_category,
        fee_desc,
        record_typ,
        purchase_identifier
    FROM {{ ref('int_settlement_detail_ca') }}
)


SELECT s.*
FROM target_data s

{% if is_incremental() %}

LEFT JOIN {{ this }} t
    ON s.capture_date = t.capture_date
    AND s.merchant_number_int = t.merchant_number_int
    AND s.batch_key = t.batch_key
    AND s.item_reference_number = t.item_reference_number
    AND s.fee_assessment_source = t.fee_assessment_source
    AND s.record_typ = t.record_typ
    AND s.interchange_qualification_code =
        t.interchange_qualification_code

WHERE t.capture_date IS NULL
   OR s.cdc_hash_key IS DISTINCT FROM t.cdc_hash_key

{% endif %}

ORDER BY s.capture_date, s.merchant_number, s.batch_key,
         s.item_reference_number, s.fee_subtype_category DESC