{{ config(
    post_hook="SELECT SYSTEM$GET_ICEBERG_TABLE_INFORMATION('{{ this }}')"    
)}}


with target_data as (
    select * from {{ ref('int_monthly_fee_detail_ca') }}
    {% if is_incremental() %}
    where report_month_year not in (
        select distinct report_month_year from {{ this }}
    )
    {% endif %}
)

select
    uuid_string() as ubc_settlement_detail_ca_sk,
    substring(regexp_replace(sysdate(),'-|:|\\.|( ){1,}',''), 1, 17)::number(17) as etlbatchid,
    to_date(sysdate()) as etl_batch_date,
    sysdate()::timestamp_ntz(6) as create_date_time,
    sysdate()::timestamp_ntz(6) as update_date_time,
    record_type,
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
    report_month_year,
    settlement_id,
    settlement_amount,
    settlement_amount_currency,
    event_type,
    event_fee_currency,
    event_fee_amount,
    adjustment_amount,
    adjustment_type,
    adjustment_amount_currency_code,
    number_of_events,
    adjustment_card_type,
    adjustment_code,
    adjustment_desc
from target_data