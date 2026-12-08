-- Purpose: Smoke-test table to verify the Vectorized Python UDF FUZZY_SCORES end-to-end via dbt CI/CD.
-- Grain: one synthetic test case.

{{ config(materialized='table', transient=true) }}

with sample_pairs as (
    select
        column1::varchar as case_name,
        column2::varchar as kind,
        column3::varchar as lhs,
        column4::varchar as rhs
    from values
        ('address_extra_detail', 'ADDRESS', 'jalan melati nomor 12', 'jalan melati nomor 12 rt 01 rw 04'),
        ('email_single_typo',    'EMAIL',   'nadiautami',            'nadiautxmi'),
        ('email_swapped_typo',   'EMAIL',   'budisantoso',           'santosobudy'),
        ('name_reordered',       'NAME',    'budi santoso',          'santoso budi')
),
scored as (
    select
        case_name,
        kind,
        lhs,
        rhs,
        {{ fuzzy_scores('kind', 'lhs', 'rhs') }} as scores
    from sample_pairs
)
select
    case_name,
    kind,
    lhs,
    rhs,
    coalesce(scores:sort::float, 0.0)  as fuzzy_sort,
    coalesce(scores:set::float, 0.0)   as fuzzy_set,
    coalesce(scores:ratio::float, 0.0) as fuzzy_ratio,
    coalesce(scores:swap::float, 0.0)  as fuzzy_swap,
    case
        when kind = 'EMAIL' then greatest(coalesce(scores:ratio::float, 0.0), coalesce(scores:swap::float, 0.0))
        else greatest(coalesce(scores:sort::float, 0.0), coalesce(scores:set::float, 0.0))
    end as fuzzy_score
from scored
