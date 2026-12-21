{{
    config(
        materialized = 'view',
        schema       = 'mart',
        alias        = 'runner'
    )
}}

-- Unit grants come straight from odd.txn so a new runner's units show before the next dbt run.
with txns as (
    select bettor_id, syndicate_id, txn_type, unit, price, won, unit_enhanced, price_enhanced
    from {{ ref('mart_txn') }}
    where txn_type <> 'unit'

    union all

    select t.bettor_id, t.syndicate_id, tt.name, t.unit, t.price, null, null, null
    from {{ source('odd', 'txn') }} t
    join {{ source('odd', 'txn_type') }} tt on tt.txn_type_id = t.txn_type_id
    where tt.name = 'unit' and t.canceled = false
)

select
    r.runner_id,
    r.bettor_id,
    r.syndicate_id,
    r.role,
    r.active,
    coalesce(r.profile_name, b.profile_name) as profile_name,
    coalesce(r.symbol, b.symbol)             as symbol,
    coalesce(r.color, b.color)               as color,
    b.membership,
    b.prepaid_syndicates,

    coalesce(sum(
        case
            when t.txn_type = 'unit' then t.unit
            when t.won               then t.unit  * t.price
            else                         -t.unit
        end
    ), 0) as balance,

    coalesce(sum(
        case
            when t.txn_type = 'unit' then t.unit
            when t.won               then t.unit_enhanced  * t.price_enhanced
            else                         -t.unit_enhanced
        end
    ), 0) as balance_enhanced

from {{ source('odd', 'runner') }} r
left join {{ source('odd', 'bettor') }} b on b.bettor_id = r.bettor_id
left join txns t
    on  t.bettor_id    = r.bettor_id
    and t.syndicate_id = r.syndicate_id

where r.active = true

group by
    r.runner_id,
    r.bettor_id,
    r.syndicate_id,
    r.role,
    r.active,
    r.profile_name,
    r.symbol,
    r.color,
    b.profile_name,
    b.symbol,
    b.color,
    b.membership,
    b.prepaid_syndicates
