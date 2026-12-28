# Pipeline design notes

Details for the build that the [proposal](pipeline-proposal.md) does not cover. They come from two earlier plans, written when the SDK and the pipeline were still one project. Where a note differs from the proposal, the proposal wins.

**Sources:**

- Threads stats pipeline: implementation plan, a private document
- [Threads analytics SDK: development plan](https://github.com/RamiKrispin/ThreadLens/blob/main/docs/threads-sdk-development-plan.md), in ThreadLens

## Replaced by the proposal

| Topic | Earlier plans | Now |
|---|---|---|
| Database | DuckDB | Postgres |
| Scheduling | macOS `launchd` or another outside scheduler | Dagster. The simple daily schedule of step 1 stays as a way back |
| Reading a post | Every 30 minutes on day one, 95 readings per post | Every 15 minutes on day one, then as in the proposal |
| Token warning | 7 days before it ends | 14 days before it ends |
| KPIs | SQL inside the database | Calculated by the SDK |

## What the SDK already does

The SDK reads, retries, checks the token and calculates KPIs. The pipeline stores and schedules. See the [SDK reference](https://github.com/RamiKrispin/ThreadLens/blob/main/sdk/docs/reference.md).

- **Version:** 0.1.0 had no release tag on December 27, 2026. Until it has one, pin the install to a commit.
- **Many posts:** `post_insights_many()` reports each failed post separately, so one failure does not lose the rest.
- **Flat rows:** every result with stats has `to_rows()`, which suits loading into tables.
- **Token renewal:** `refresh_token()` returns a new token but does not store it. The pipeline has to save it safely.

## Facts about the data

- **No history:** Meta gives current totals for posts, followers and demographics. An older post imported today gets today's totals, never its past growth.
- **Days start at midnight Pacific time.** Meta names the field `end_time`, but it holds the start of the day. Keep Meta's timestamp, and store all times in UTC.
- **Account views have daily values.** Likes, replies, reposts, quotes and link clicks are totals for the requested period. Store the exact period, and never add up periods that overlap.
- **Account views seem to include post views,** although Meta calls them profile views.
- **Account stats go back about two years.** Threads refuses older periods.
- **Demographics** need at least 100 followers and come as one breakdown per request. The groups may not cover all followers, so store the share they cover.
- **Reposts** of other people's posts have no stats of their own. Record them as not applicable, not as zero.
- **Request allowance:** at least 48,000 requests per account in 24 hours. Count retries and extra pages too.

## Storage

These tables were the starting point for sub-step 2.2. The tables as built are in [migrations](../src/threads_pipeline/migrations). To change them later, add the next numbered file: a used file never changes. Every key starts with the account ID.

| Table | One row per | Notes |
|---|---|---|
| Posts | Post | Publication time, type, topic, link, first and last time seen. Text is off by default |
| Runs | Run | Start, end, period requested, SDK version, status and counts |
| Post readings | Post and run | Time read, time planned, each count and its status |
| Account views by day | Metric and day | Meta may revise a day: keep each reading, and use the latest |
| Account totals | Run, period and metric | Totals of different periods are not additive |
| Link clicks | Run, period and link | Do not match clicks to a post only because the link is the same |
| Followers | Run | Count and time read |
| Demographics | Run, breakdown and group | Count and share of followers covered |
| Rows set aside | Rejected row | Reason and the raw file it came from |

- **IDs are text,** never numbers. They are too long to be safe as decimals.
- **Missing counts stay empty,** with a status that says why. Never store zero for a missing value.
- **A saved reading never changes.** Corrections come from loading the raw files again.
- **A reading and its "done" mark are saved together,** so a restart cannot repeat or lose it.
- **No database transaction stays open** during a request to Threads.
- **A post missing from one list is not proof that it was deleted.**

## Recording

- **Check the account first.** The settings file holds the expected account ID. A run stops before saving if the token belongs to another account.
- **One run at a time.** A second run stops with a clear message.
- **Plan readings from the publication time,** not from the last reading, and save both the planned and the actual time.
- **After downtime,** take one current reading and mark the missed ones as gaps. Never estimate them.
- **Finding new posts:** start slightly before the last successful search, and look again at the last 7 days once a day to catch late changes.
- **If one post fails,** continue with the others. If the token is revoked or belongs to another account, stop.
- **If the request limit is reached,** new posts come first and the remaining work waits.

The SDK compares posts at fixed ages, using the first reading at or after the age:

| Age | Latest reading accepted |
|---|---|
| 1, 6 and 12 hours | 20 minutes later |
| 24 hours | 30 minutes later |
| 48 hours | 2 hours later |
| 7 days | 6 hours later |

## Token and privacy

- **Never save Meta's paging links.** They contain the token.
- **Never log** the token, post text, account name or full request addresses.
- **Replace the token in one step,** and only after the new one works. A renewed token can differ from the old one.
- **Renewal rules:** the token must be at least 24 hours old and not yet ended. A private profile also needs fresh consent after 90 days.
- **Keep the app secret out of the pipeline.** It is needed only when a new token is created by hand.
- **Raw readings, database files, backups and logs** stay in the private folder, outside this repository.

## Checks, alerts and backups

- **Bad rows are stopped when they are loaded.** The hourly checks therefore don't block the KPIs: one bad row must not stop the rest.
- **A check that can't be made changes nothing.** Without a network, a rejected token stays an open problem.
- **The checks wait 15 minutes after a start,** so that catching up is not reported as a problem.
- **The heartbeat means "all is well, or you were told".** It stops when a check fails to run or an alert can't be sent.
- **An hourly heartbeat instead of a daily one** shows within hours that the Mac is off.
- **Dagster's own database is not in the backup.** It holds only logs of runs.

## Found in the review of step 5

- **A lock on a file does not reach from the Mac into a container.** While Dagster is on, the commands that read Threads or change the token therefore run in its container.
- **The web page of Dagster has no password.** It accepts commands that another website sends through the browser, so it runs read-only.
- **The containers have fixed names.** A second private folder on the same Mac is refused, because it would take them over.
- **The KPIs are calculated from all readings every hour.** Measured with made-up data at 10 posts a day: 2 seconds after a month, and 26 seconds with 3 GB of memory after a year. Before the second year, calculate only posts with new readings.
- **At 10 posts a day, new posts start up to 40 runs an hour,** because every post has its own quarter of an hour. That is about 300,000 small folders a year. Listing 100,000 of them takes less than a second.

## Tests worth keeping

All of these use made-up data and need no token.

- Load the same reading twice: no new rows.
- Load a reading with a missing count and one with a real zero: they stay different.
- Stop a run halfway, start it again: the result matches a run without the stop.
- Use a token for another account: nothing is saved.
- Simulate 31 days, including time when the Mac was off: planned readings and gaps are correct.
- Search logs and saved files for the test token: it never appears.
