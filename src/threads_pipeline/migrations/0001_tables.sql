-- `readings` holds what Threads returned. `kpis` is calculated from it and can be replaced.

create function readings.valid_count(value bigint, status text) returns boolean
language sql immutable
return (value is not null) = (status = 'ok')
    and coalesce(value, 0) >= 0
    and status in ('ok', 'missing', 'unsupported', 'not_applicable', 'invalid');

create table readings.runs (
    run_id text primary key,
    source text not null check (source in ('recorder', 'notebooks')),
    account_id text not null,
    started_at timestamptz not null,
    finished_at timestamptz not null,
    planned_for timestamptz,
    complete boolean not null,
    requests_sent integer,
    token_expires_at timestamptz,
    failures json not null,
    warnings json not null,
    versions json not null,
    readings_sha256 text not null,
    loaded_at timestamptz not null default now()
);

create table readings.posts (
    account_id text not null,
    post_id text not null,
    published_at timestamptz not null,
    media_type text,
    permalink text,
    shortcode text,
    topic_tag text,
    is_quote_post boolean,
    has_replies boolean,
    link_attachment_url text,
    root_id text,
    replied_to_id text,
    details_seen_at timestamptz, -- when the columns above were read. Empty for notebook readings
    first_seen_at timestamptz not null,
    last_seen_at timestamptz not null,
    primary key (account_id, post_id)
);

create table readings.post_readings (
    account_id text not null,
    post_id text not null,
    observed_at timestamptz not null,
    views bigint, views_status text not null,
    likes bigint, likes_status text not null,
    replies bigint, replies_status text not null,
    reposts bigint, reposts_status text not null,
    quotes bigint, quotes_status text not null,
    shares bigint, shares_status text not null,
    likes_reliable boolean not null,
    run_id text not null references readings.runs,
    primary key (account_id, post_id, observed_at),
    foreign key (account_id, post_id) references readings.posts,
    check (readings.valid_count(views, views_status)),
    check (readings.valid_count(likes, likes_status)),
    check (readings.valid_count(replies, replies_status)),
    check (readings.valid_count(reposts, reposts_status)),
    check (readings.valid_count(quotes, quotes_status)),
    check (readings.valid_count(shares, shares_status))
);

-- Meta may revise a day, so a day has one row per reading. Use the latest: never add them up.
create table readings.account_days (
    account_id text not null,
    pacific_date date not null,
    observed_at timestamptz not null,
    since timestamptz not null,
    until timestamptz not null,
    views bigint, views_status text not null,
    likes bigint, likes_status text not null,
    replies bigint, replies_status text not null,
    reposts bigint, reposts_status text not null,
    quotes bigint, quotes_status text not null,
    clicks bigint, clicks_status text not null,
    run_id text not null references readings.runs,
    primary key (account_id, pacific_date, observed_at),
    check (readings.valid_count(views, views_status)),
    check (readings.valid_count(likes, likes_status)),
    check (readings.valid_count(replies, replies_status)),
    check (readings.valid_count(reposts, reposts_status)),
    check (readings.valid_count(quotes, quotes_status)),
    check (readings.valid_count(clicks, clicks_status))
);

create table readings.account_views_by_day (
    account_id text not null,
    pacific_date date not null,
    observed_at timestamptz not null,
    end_time timestamptz not null, -- as Meta names it, but it is the start of the day
    views bigint, views_status text not null,
    run_id text not null references readings.runs,
    primary key (account_id, pacific_date, observed_at),
    check (readings.valid_count(views, views_status))
);

create table readings.link_clicks (
    account_id text not null,
    since timestamptz not null,
    until timestamptz not null,
    url text not null,
    observed_at timestamptz not null,
    clicks bigint, clicks_status text not null,
    run_id text not null references readings.runs,
    primary key (account_id, since, until, url, observed_at),
    check (readings.valid_count(clicks, clicks_status))
);

create table readings.followers (
    account_id text not null,
    observed_at timestamptz not null,
    time_is_exact boolean not null, -- false when only the day is known. The time is then noon
    followers bigint, followers_status text not null,
    run_id text not null references readings.runs,
    primary key (account_id, observed_at),
    check (readings.valid_count(followers, followers_status))
);

create table readings.demographic_breakdowns (
    account_id text not null,
    breakdown text not null,
    observed_at timestamptz not null,
    time_is_exact boolean not null,
    status text not null,
    covered_share double precision,
    run_id text not null references readings.runs,
    primary key (account_id, breakdown, observed_at)
);

create table readings.demographics (
    account_id text not null,
    breakdown text not null,
    observed_at timestamptz not null,
    group_code text not null,
    group_name text not null,
    followers bigint not null check (followers >= 0),
    share double precision,
    run_id text not null references readings.runs,
    primary key (account_id, breakdown, observed_at, group_code)
);

-- Rows that failed a check. `row_json` is text, because a bad row may not be valid for `json`.
create table readings.rows_set_aside (
    run_id text not null references readings.runs,
    table_name text not null,
    row_number integer not null,
    reason text not null,
    row_json text not null,
    primary key (run_id, table_name, row_number)
);

create view readings.latest_account_days as
select distinct on (account_id, pacific_date) *
from readings.account_days
order by account_id, pacific_date, observed_at desc;

-- The KPI tables have the columns of the SDK results. Rates are fractions: 0.05 means 5%.

create table kpis.refreshes (
    refreshed_at timestamptz not null,
    sdk text not null,
    sdk_commit text
);

create table kpis.post_readings (
    account_id text not null,
    post_id text not null,
    observed_at timestamptz not null,
    age_hours double precision,
    views bigint,
    engagements bigint,
    likes_from text not null,
    engagement_rate double precision,
    conversation_rate double precision,
    amplification_rate double precision,
    primary key (account_id, post_id, observed_at)
);

create table kpis.posts ( -- the latest reading of each post
    account_id text not null,
    post_id text not null,
    observed_at timestamptz not null,
    age_hours double precision,
    views bigint,
    engagements bigint,
    likes_from text not null,
    engagement_rate double precision,
    conversation_rate double precision,
    amplification_rate double precision,
    views_after_24h bigint,
    engagements_after_24h bigint,
    first_24h_share_of_views double precision,
    first_24h_share_of_engagements double precision,
    primary key (account_id, post_id)
);

create table kpis.post_comparisons ( -- against the median of the 20 posts published before it
    account_id text not null,
    post_id text not null,
    kpi text not null,
    typical double precision,
    times_typical double precision,
    posts_measured integer not null,
    primary key (account_id, post_id, kpi)
);

create table kpis.post_growth (
    account_id text not null,
    post_id text not null,
    observed_from timestamptz not null,
    observed_to timestamptz not null,
    hours double precision not null,
    views_gained bigint,
    engagements_gained bigint,
    views_per_hour double precision,
    engagements_per_hour double precision,
    decreased text not null,
    primary key (account_id, post_id, observed_to)
);

create table kpis.post_milestones (
    account_id text not null,
    post_id text not null,
    label text not null,
    status text not null,
    observed_at timestamptz,
    age_hours double precision,
    views bigint,
    engagements bigint,
    primary key (account_id, post_id, label)
);

create table kpis.posts_per_week (
    account_id text not null,
    week_start date not null, -- a Monday, in UTC
    posts integer not null,
    primary key (account_id, week_start)
);

create table kpis.account_days (
    account_id text not null,
    pacific_date date not null,
    since timestamptz not null,
    until timestamptz not null,
    views bigint,
    likes_per_1000_views double precision,
    replies_per_1000_views double precision,
    reposts_per_1000_views double precision,
    quotes_per_1000_views double precision,
    clicks_per_1000_views double precision,
    average_7_days double precision, -- of the views
    primary key (account_id, pacific_date)
);

create table kpis.account_weeks ( -- each full week against the week before it
    account_id text not null,
    week_start date not null, -- a Monday, in Pacific time
    current_since timestamptz not null,
    current_until timestamptz not null,
    previous_since timestamptz not null,
    previous_until timestamptz not null,
    metric text not null,
    current bigint,
    previous bigint,
    change bigint,
    change_rate double precision,
    primary key (account_id, week_start, metric)
);

create table kpis.follower_growth (
    account_id text not null,
    observed_from timestamptz not null,
    observed_to timestamptz not null,
    hours double precision not null,
    followers_gained bigint,
    primary key (account_id, observed_to)
);

create table kpis.demographic_changes (
    account_id text not null,
    breakdown text not null,
    observed_from timestamptz not null,
    observed_to timestamptz not null,
    group_code text not null,
    group_name text not null,
    share_before double precision,
    share_now double precision,
    share_change double precision,
    followers_change bigint not null,
    primary key (account_id, breakdown, observed_to, group_code)
);
