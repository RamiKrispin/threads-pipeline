-- Values that are kept, but look unusual. A flag is a reason to look, not proof of an error.
create view readings.flags as
with totals as (
    select account_id, post_id, observed_at, metric, value,
        lag(value) over (partition by account_id, post_id, metric order by observed_at) as before
    from readings.post_readings
    cross join lateral (values ('views', views), ('replies', replies)) as counts (metric, value)
    where value is not null
), days as materialized (
    select account_id, pacific_date, until, views
    from readings.latest_account_days
    where views is not null
), followers as (
    select account_id, observed_at, followers as value,
        lag(followers) over (partition by account_id order by observed_at) as before
    from readings.followers
    where time_is_exact and followers is not null
)
select account_id, 'total fell' as flag, observed_at as at, post_id, metric,
    before::double precision as expected, value::double precision as value
from totals
where value < before
union all
-- More than 10 times the median of the 28 days before, or less than a tenth of it.
select days.account_id, 'unusual day', until, null, 'views', usual.median, views
from days
cross join lateral (
    select percentile_cont(0.5) within group (order by earlier.views) as median, count(*) as days
    from days as earlier
    where earlier.account_id = days.account_id
        and earlier.pacific_date between days.pacific_date - 28 and days.pacific_date - 1
) as usual
where usual.days >= 14
    and greatest(views, usual.median) >= 100
    and (views > 10 * usual.median or views * 10 < usual.median)
union all
-- A change of more than a fifth between two readings.
select account_id, 'unusual change', observed_at, null, 'followers', before, value
from followers
where abs(value - before) >= 50 and abs(value - before) * 5 > before;
