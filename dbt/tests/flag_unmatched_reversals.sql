{{ config(severity='warn') }}
select * from {{ ref('int_unmatched_reversals') }}
