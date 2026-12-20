{{ config(severity='warn') }}
select * from {{ ref('int_conflicting_payments') }}
