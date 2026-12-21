{{
    config(
        materialized = 'table',
        schema       = 'mart',
        alias        = 'league'
    )
}}

with season_status as (
    select distinct on (league_id)
        league_id,
        case
            when current_date between pre_dt and reg_start_dt - interval '1 day'  then 'preseason'
            when current_date between reg_start_dt and reg_end_dt                 then 'regular season'
            when current_date between post_start_dt and champ_dt                  then 'playoffs'
            else                                                                       'offseason'
        end as status
    from {{ ref('season') }}
    where current_date >= coalesce(pre_dt, reg_start_dt)
    order by league_id, champ_dt desc
),

-- Current season per league: the earliest season whose champ_dt hasn't happened yet,
-- falling back to the latest season when none are upcoming.
current_season as (
    select distinct on (league_id)
        league_id,
        season_id as current_season_id
    from {{ ref('season') }}
    order by
        league_id,
        (champ_dt >= current_date) is true desc,
        case when champ_dt >= current_date then champ_dt end,
        yr desc
),

season_max_yr as (
    select
        league_id,
        max(yr) as yr_data
    from {{ ref('mart_season') }}
    group by league_id
),

season_start as (
    select
        league_id,
        max(reg_start_dt) as season_start_dt
    from {{ ref('season') }}
    group by league_id
),

-- Newest Open per league. A finished one keeps showing until the next season's exists.
latest_open as (
    select distinct on (league_id)
        league_id,
        syndicate_id as open_syndicate_id,
        not is_completed as is_open
    from {{ source('odd', 'syndicate') }}
    where is_open
    order by league_id, yr desc
),

game_dates_summary as (
    select
        league_id,
        max(game_dt) filter (where game_dt <= current_date) as last_game_dt,
        bool_or(game_dt = current_date)                     as has_game_today
    from {{ ref('mart_league_game_dates') }}
    group by league_id
)

select
    l.league_id,
    l.abbr,
    l.name,
    l.sport,
    l.yr_orig,
    my.yr_data,
    cs.current_season_id,
    l.weather,
    coalesce(s.status, 'offseason')                                 as status,
    ss.season_start_dt,
    case
        when coalesce(s.status, 'offseason') != 'offseason'
             and coalesce(gd.has_game_today, false)                 then current_date
        else gd.last_game_dt
    end                                                              as lastscheddate,
    lo.open_syndicate_id,
    coalesce(lo.is_open, false)                                      as is_open

from {{ ref('league') }} l
left join season_status s on s.league_id = l.league_id
left join season_max_yr my on my.league_id = l.league_id
left join current_season cs on cs.league_id = l.league_id
left join season_start ss on ss.league_id = l.league_id
left join latest_open lo on lo.league_id = l.league_id
left join game_dates_summary gd on gd.league_id = l.league_id
