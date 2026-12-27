with mmmthsq_activity_totals as (
    select
        coalesce(trim(merchant_number), '') as merchant_number,
        ifnull(merchant_number_int, 0) as merchant_number_int,
        coalesce(trim(corporate), '') as corporate,
        coalesce(trim(region), '') as region,
        coalesce(trim(principal), '') as principal,
        coalesce(trim(associate), '') as associate,
        coalesce(trim(chain), '') as chain,
        concat(corporate, region, principal, associate, chain) as hierarchy,
        cast(year as number(38,0)) as year,
        try_cast(month as number(38,0)) as month,
        concat(
            left(monthname(date_from_parts(2000, try_cast(month as number), 1)), 3),
            '-',
            year
        ) as report_month_year,
        ifnull(minimum_bill_adjustments, 0) as mm_mth_min_bill_adjustments,
        ifnull(settlement_scan_charges, 0) as mm_mth_stlmnt_scn_charges,
        ifnull(settlement_monetary_charges, 0) as mm_mth_stlmnt_mon_charges,
        case
            when corporate = '055' and region = '50' then 'USD'
            else 'CAD'
        end as event_fee_currency
    from {{ source('gmas.conformed', 'mmmthsq_activity_totals_ca') }}
    where coalesce(cast(current_ind as varchar), '') = '0'
        and try_cast(etlbatchid as number(17,0)) = (
            select max(try_cast(etlbatchid as number(17,0)))
            from {{ source('gmas.conformed', 'mmmthsq_activity_totals_ca') }}
            where coalesce(cast(current_ind as varchar), '') = '0'
        )
),

hierarchy_master as (
    select distinct
        merchant_number_int,
        geographical_region
    from {{ source('common_utils.conformed', 'hierarchy_master') }}
    where hierarchy_config_name = 'G-MAS'
),

dim_merchant_info as (
    select distinct
        merchant_number,
        hierarchy,
        dba_name
    from {{ source('gmas.conformed', 'dim_merchant_information') }}
    where coalesce(current_ind, '') = '0'
),

dim_charge as (
    select
        corporate,
        charge_type,
        charge_type_desc
    from {{ source('gmas.conformed', 'dim_charge_type') }}
    where current_ind = 0
),

auth_adjustments as (
    select
        'aggregatedAuthorizationFees' as adjustment_type,
        coalesce(trim(auth.mm_mau_merchant_number), '') as merchant_number,
        cast(
            cast(auth.mm_mau_cc as varchar) || lpad(cast(auth.mm_mau_yy as varchar), 2, '0')
            as number(38,0)
        ) as year,
        auth.mm_mau_month as month,
        (ifnull(auth.mm_mau_fee_over, 0) + ifnull(auth.mm_mau_fee_under, 0)) * -1 as adjustment_amount,
        (ifnull(auth.mm_mau_nbr_over, 0) + ifnull(auth.mm_mau_nbr_under, 0)) as number_of_events,
        coalesce(trim(auth.mm_mau_card_type), '') as adjustment_card_type,
        coalesce(trim(auth.mm_mau_charge_type), '') as adjustment_code,
        dct.charge_type_desc as adjustment_desc
    from {{ source('gmas.conformed', 'mmmausq_auth_ca') }} as auth
    left join dim_charge as dct
        on coalesce(trim(auth.mm_mau_charge_type), '') = coalesce(trim(dct.charge_type), '')
        and coalesce(trim(auth.mm_mau_corporate), '') = coalesce(trim(dct.corporate), '')
),

misc_adjustments as (
    select
        'miscellaneousAdjustment' as adjustment_type,
        coalesce(trim(misc.merchant_number), '') as merchant_number,
        misc.year,
        misc.month,
        ifnull(misc.amount_lm, 0) * -1 as adjustment_amount,
        ifnull(misc.quantity_lm, 0) as number_of_events,
        '' as adjustment_card_type,
        coalesce(trim(misc.charge_type), '') as adjustment_code,
        coalesce(dct.charge_type_desc, 'MANUALLY APPLIED FEE OR REBATE') as adjustment_desc
    from {{ source('gmas.conformed', 'mmmissq_misc_ca') }} as misc
    left join dim_charge as dct
        on coalesce(trim(misc.charge_type), '') = coalesce(trim(dct.charge_type), '')
        and coalesce(trim(misc.corporate), '') = coalesce(trim(dct.corporate), '')
    where misc.current_ind = 0
),

equip_raw as (
    select
        coalesce(trim(mm_meq_corporate), '') as corporate,
        coalesce(trim(mm_meq_merchant_number), '') as merchant_number,
        mm_meq_year as year,
        mm_meq_month as month,
        coalesce(trim(mm_meq_charge_type), '') as charge_type,
        sum(mm_meq_amt_lm) as amt_lm,
        sum(try_cast(replace(equip.mm_meq_tax1_lm, 'X', '0') as number(38,9))) as tax1_lm,
        sum(try_cast(replace(equip.mm_meq_tax2_lm, 'X', '0') as number(38,9))) as tax2_lm,
        sum(try_cast(replace(equip.mm_meq_tax3_lm, 'X', '0') as number(38,9))) as tax3_lm,
        sum(mm_meq_qty_mtd) as qty_mtd
    from {{ source('gmas.conformed', 'mmmeqsq_equip_ca') }} as equip
    where equip.current_ind = '0'
    group by corporate, merchant_number, year, month, charge_type
),

equip_adjustments as (
    select
        'EquipmentAdjustment' as adjustment_type,
        equip_raw.merchant_number,
        equip_raw.year,
        equip_raw.month,
        (ifnull(equip_raw.amt_lm, 0)
         + ifnull(equip_raw.tax1_lm, 0)
         + ifnull(equip_raw.tax2_lm, 0)
         + ifnull(equip_raw.tax3_lm, 0)) * -1 as adjustment_amount,
        ifnull(equip_raw.qty_mtd, 0) as number_of_events,
        '' as adjustment_card_type,
        equip_raw.charge_type as adjustment_code,
        coalesce(dct.charge_type_desc, 'MANUALLY APPLIED FEE OR REBATE') as adjustment_desc
    from equip_raw
    left join dim_charge as dct
        on coalesce(trim(equip_raw.charge_type), '') = coalesce(trim(dct.charge_type), '')
        and coalesce(trim(equip_raw.corporate), '') = coalesce(trim(dct.corporate), '')
),

reclass_f1 as (
    select
        merchant_number,
        batch_key,
        item_reference_number,
        capture_date,
        etlbatchid,
        sum(
            ifnull(pi_fee_amount, 0)
            + ifnull(discount_fee_amount, 0)
            + ifnull(interchange_pi_amount, 0)
            + ifnull(interchange_pct_amount, 0)
        ) as total_reversal_repost_fee
    from {{ source('gmas.conformed', 'ca_monetary_surcharge_assessment_fee') }}
    where record_type = 'F1'
        and fee_sub_type in ('R', 'G')
        and etl_batch_date >= current_date - 180
    group by merchant_number, batch_key, item_reference_number, capture_date, etlbatchid
),

reclass_a1 as (
    select
        merchant_number,
        batch_key,
        item_reference_number,
        capture_date,
        sum(
            ifnull(pi_fee_amount, 0)
            + ifnull(discount_fee_amount, 0)
            + ifnull(interchange_pi_amount, 0)
            + ifnull(interchange_pct_amount, 0)
        ) as total_assessment_fee
    from {{ source('gmas.conformed', 'ca_monetary_surcharge_assessment_fee') }}
    where record_type = 'A1'
        and etl_batch_date >= current_date - 180
    group by merchant_number, batch_key, item_reference_number, capture_date
),

reclass_combined as (
    select
        f1.merchant_number,
        f1.capture_date,
        f1.total_reversal_repost_fee + coalesce(a1.total_assessment_fee, 0) as total_reclassification_assessment_fee
    from reclass_f1 as f1
    left join reclass_a1 as a1
        on f1.merchant_number = a1.merchant_number
        and f1.batch_key = a1.batch_key
        and f1.item_reference_number = a1.item_reference_number
        and f1.capture_date = a1.capture_date
),

reclass_adjustments as (
    select
        'aggregatedSchemeFeesVariance' as adjustment_type,
        cast(merchant_number as varchar) as merchant_number,
        cast(left(to_char(capture_date, 'YYYYMM'), 4) as number(38,0)) as year,
        cast(right(to_char(capture_date, 'YYYYMM'), 2) as number(38,0)) as month,
        sum(total_reclassification_assessment_fee) * -1 as adjustment_amount,
        1 as number_of_events,
        '' as adjustment_card_type,
        '-1' as adjustment_code,
        'RECLASSIFICATION FEE VARIANCE' as adjustment_desc
    from reclass_combined
    group by merchant_number, year, month
),

all_adjustments as (
    select * from auth_adjustments
    union all
    select * from misc_adjustments
    union all
    select * from equip_adjustments
    union all
    select * from reclass_adjustments
),

pay_deduped as (
    select
        corporate, 
		region, 
		principal, 
		associate, 
		chain, 
		hierarchy,
		merchant_number_int as pay_merchant_number_int,
		payment_amount, 
		alpha_currency_code,
        concat(payment_reference_number, payment_reference_number_suf) as settlement_id,
        payment_reference_number, 
		processing_date,				
        case
            when processing_date = last_day(processing_date, 'month')
                then processing_date
            when processing_date between dateadd('day', -1, date_trunc('month', processing_date))
                and dateadd('day', 10, date_trunc('month', processing_date))
                then dateadd('day', -1, date_trunc('month', processing_date))
        end as date_range_pay
    from (
        select *
        from (
            select
                corporate, 
				region, 
				principal, 
				associate, 
				chain, 
				hierarchy,
				payment_amount, 
				alpha_currency_code,
				payment_reference_number, payment_reference_number_suf,
				processing_date, 
				payment_advice_pay_ca_sk,
				merchant_number_int, 
				etlbatchid
            from {{ source('gmas.conformed', 'payment_advice_pay_ca') }}
            qualify row_number() over (
                partition by payment_advice_pay_ca_sk
                order by etlbatchid desc
            ) = 1
        )
        qualify row_number() over (
            partition by hierarchy, 
			merchant_number_int, 
			processing_date, 
			payment_reference_number
            order by payment_reference_number_suf desc
        ) = 1
    )
),

payment_fee_base as (
    select distinct
        processing_date,
        payment_ref_number,
        ltrim(merchant_number, '0') as merchant_number,
        corp,
        region,
        principal,
        associate,
        chain,
        hierarchy
    from {{ source('gmas.conformed', 'payment_advice_fee_ca') }}
    where coalesce(trim(debtor_reference_number), '') = ''
        and (coalesce(trim(fee_type), '') = '' or coalesce(trim(fee_type), '') not in ('C', 'D'))
),

fee_pay_join as (
    select
        monthly_fees.merchant_number,
        pay.date_range_pay,
        listagg(distinct pay.settlement_id, '-') within group (order by pay.settlement_id asc) as settlement_id,
        sum(pay.payment_amount) as settlement_amount,
        max(pay.alpha_currency_code) as settlement_amount_currency
    from payment_fee_base as monthly_fees
    left join pay_deduped as pay
        on coalesce(trim(monthly_fees.payment_ref_number), '') = coalesce(trim(pay.payment_reference_number), '')
        and monthly_fees.processing_date = pay.processing_date
        and coalesce(trim(monthly_fees.hierarchy), '') = coalesce(trim(pay.hierarchy), '')
		and try_cast(monthly_fees.merchant_number as number(38,0)) = pay.pay_merchant_number_int
    group by
        monthly_fees.merchant_number,
        monthly_fees.corp,
        monthly_fees.region,
        monthly_fees.principal,
        monthly_fees.associate,
        monthly_fees.chain,
        pay.date_range_pay
    having pay.date_range_pay is not null
),

mmmthsq_with_joins as (
    select
        mmmthsq.*,
        hm.geographical_region,
        dmi.dba_name as merchant_name,
        fpj.settlement_id,
        fpj.settlement_amount,
        fpj.settlement_amount_currency
    from mmmthsq_activity_totals as mmmthsq
    left join hierarchy_master as hm
        on mmmthsq.merchant_number_int = hm.merchant_number_int
    left join dim_merchant_info as dmi
        on coalesce(trim(mmmthsq.merchant_number), '') = dmi.merchant_number
        and mmmthsq.hierarchy = dmi.hierarchy
    left join fee_pay_join as fpj
        on coalesce(trim(mmmthsq.merchant_number), '') = coalesce(trim(fpj.merchant_number), '')
        and fpj.date_range_pay >= last_day(date_from_parts(mmmthsq.year, mmmthsq.month, 1), 'month')
),

adj_joined as (
    select distinct
        'Monthly' as record_type,
        mmmthsq.geographical_region,
        mmmthsq.hierarchy,
        mmmthsq.corporate,
        mmmthsq.region,
        mmmthsq.principal,
        mmmthsq.associate,
        mmmthsq.chain,
        mmmthsq.merchant_number,
        ifnull(mmmthsq.merchant_number_int, 0) as merchant_number_int,
        mmmthsq.merchant_name,
        mmmthsq.report_month_year,
        mmmthsq.settlement_id,
        ifnull(mmmthsq.settlement_amount, 0) as settlement_amount,
        ifnull(mmmthsq.settlement_amount_currency, mmmthsq.event_fee_currency) as settlement_amount_currency,
        'aggregateAdjustments' as event_type,
        mmmthsq.event_fee_currency,
        mmmthsq.mm_mth_min_bill_adjustments,
        mmmthsq.mm_mth_stlmnt_scn_charges,
        mmmthsq.mm_mth_stlmnt_mon_charges,
        adj.adjustment_amount,
        adj.adjustment_type,
        adj.number_of_events,
        adj.adjustment_card_type,
        adj.adjustment_code,
        adj.adjustment_desc
    from mmmthsq_with_joins as mmmthsq
    left join all_adjustments as adj
        on coalesce(trim(adj.merchant_number), '') = coalesce(trim(mmmthsq.merchant_number), '')
        and adj.year = mmmthsq.year
        and adj.month = mmmthsq.month
),

min_bill_rows as (
    select distinct
        'Monthly' as record_type,
        geographical_region,
        hierarchy,
        corporate,
        region,
        principal,
        associate,
        chain,
        merchant_number,
        ifnull(merchant_number_int, 0) as merchant_number_int,
        merchant_name,
        report_month_year,
        settlement_id,
        ifnull(settlement_amount, 0) as settlement_amount,
        ifnull(settlement_amount_currency, event_fee_currency) as settlement_amount_currency,
        'aggregateAdjustments' as event_type,
        event_fee_currency,
        (mm_mth_min_bill_adjustments * -1) as adjustment_amount,
        'MinimumBilingAdjustment' as adjustment_type,
        case when mm_mth_min_bill_adjustments <> 0 then 1 else 0 end as number_of_events,
        '' as adjustment_card_type,
        '' as adjustment_code,
        'MANUALLY APPLIED FEE OR REBATE' as adjustment_desc
    from mmmthsq_with_joins
    where ifnull(mm_mth_min_bill_adjustments, 0) <> 0
),

scn_charge_rows as (
    select distinct
        'Monthly' as record_type,
        geographical_region,
        hierarchy,
        corporate,
        region,
        principal,
        associate,
        chain,
        merchant_number,
        ifnull(merchant_number_int, 0) as merchant_number_int,
        merchant_name,
        report_month_year,
        settlement_id,
        ifnull(settlement_amount, 0) as settlement_amount,
        ifnull(settlement_amount_currency, event_fee_currency) as settlement_amount_currency,
        'aggregateAdjustments' as event_type,
        event_fee_currency,
        (mm_mth_stlmnt_scn_charges * -1) as adjustment_amount,
        'ScanAdjustment' as adjustment_type,
        case when mm_mth_stlmnt_scn_charges <> 0 then 1 else 0 end as number_of_events,
        '' as adjustment_card_type,
        '' as adjustment_code,
        'MANUALLY APPLIED FEE OR REBATE' as adjustment_desc
    from mmmthsq_with_joins
    where ifnull(mm_mth_stlmnt_scn_charges, 0) <> 0
),

monetary_charge_rows as (
    select distinct
        'Monthly' as record_type,
        geographical_region,
        hierarchy,
        corporate,
        region,
        principal,
        associate,
        chain,
        merchant_number,
        ifnull(merchant_number_int, 0) as merchant_number_int,
        merchant_name,
        report_month_year,
        settlement_id,
        ifnull(settlement_amount, 0) as settlement_amount,
        ifnull(settlement_amount_currency, event_fee_currency) as settlement_amount_currency,
        'aggregateAdjustments' as event_type,
        event_fee_currency,
        (mm_mth_stlmnt_mon_charges * -1) as adjustment_amount,
        'monetaryCharge' as adjustment_type,
        case when mm_mth_stlmnt_mon_charges <> 0 then 1 else 0 end as number_of_events,
        '' as adjustment_card_type,
        '' as adjustment_code,
        'AGGREGATED PER-TRANSACTION FEES' as adjustment_desc
    from mmmthsq_with_joins
    where ifnull(mm_mth_stlmnt_mon_charges, 0) <> 0
),

all_rows_combined as (
    select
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
        adjustment_amount,
        adjustment_type,
        number_of_events,
        adjustment_card_type,
        adjustment_code,
        adjustment_desc
    from adj_joined
    where adjustment_amount is not null

    union all

    select * from min_bill_rows

    union all

    select * from scn_charge_rows

    union all

    select * from monetary_charge_rows
),

event_fee_calc as (
    select
        merchant_number,
        merchant_number_int,
        report_month_year,
        settlement_id,
        event_fee_currency,
        sum(adjustment_amount) as event_fee_amount
    from all_rows_combined
    where adjustment_amount <> 0
        and cast(adjustment_amount as number(38,9)) <> 0
    group by
        merchant_number,
        merchant_number_int,
        report_month_year,
        settlement_id,
        event_fee_currency
),

final as (
    select
        arc.record_type,
        arc.geographical_region,
        arc.hierarchy,
        arc.corporate,
        arc.region,
        arc.principal,
        arc.associate,
        arc.chain,
        arc.merchant_number,
        arc.merchant_number_int,
        arc.merchant_name,
        arc.report_month_year,
        arc.settlement_id,
        arc.settlement_amount,
        arc.settlement_amount_currency,
        arc.event_type,
        arc.event_fee_currency,
        efc.event_fee_amount,
        cast(arc.adjustment_amount as number(38,9)) as adjustment_amount,
        arc.adjustment_type,
        arc.event_fee_currency as adjustment_amount_currency_code,
        case
            when arc.number_of_events = 0 and arc.adjustment_amount <> 0 then 1
            else arc.number_of_events
        end as number_of_events,
        arc.adjustment_card_type,
        arc.adjustment_code,
        arc.adjustment_desc
    from all_rows_combined as arc
    left join event_fee_calc as efc
        on arc.merchant_number = efc.merchant_number
        and arc.merchant_number_int = efc.merchant_number_int
        and arc.report_month_year = efc.report_month_year
        and coalesce(arc.settlement_id, '') = coalesce(efc.settlement_id, '')
        and arc.event_fee_currency = efc.event_fee_currency
    where arc.adjustment_amount <> 0
        and cast(arc.adjustment_amount as number(38,9)) <> 0
)

select * from final
