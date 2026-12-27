# Threads data pipeline: proposal

> Copy of the [original Claude Doc](https://claude.ai/artifact/T9hTXp2N56LGvzwrp8FUne), taken on December 27, 2026. The original is the working version. Real stats, the token end date and the model chosen for each sub-step are left out here.

Build a private, containerized pipeline that records your Threads stats on the dedicated Mac, checks them, and stores the history in a database. It runs on Dagster with Postgres. I recommend building a simple daily recorder first, because a day that is not recorded cannot be recovered.

## The pipeline at a glance

![Threads API, then Dagster, the recorder, data quality checks, Postgres and the KPI tables, with the private folder, alerts and backup beside them](images/pipeline-at-a-glance.svg)

## Requirements

The first three come from what you said on the call; correct any that are wrong.

| Requirement | What it means |
| --- | --- |
| Separate and private | Its own private repository. It installs the SDK from ThreadLens at a fixed version |
| Generic | No account names, tokens or stats in the code. Running it never creates a commit, so it could be made public later |
| Portable | Runs in containers on the dedicated Mac. Moving means copying the private folder and restoring a backup |
| Complete | Records posts, account stats, followers and demographics every day, and reads new posts more often |
| Checked | Every reading passes data quality checks before it reaches a KPI |
| Robust | Retries failures, catches up after downtime, never saves a reading twice and keeps nightly backups |
| Visible | Shows every run, and alerts you when something fails or a day is missed |
| Room for more jobs | Another job can be added without changing this one |

**How often to read a post:** every 15 minutes on day one, every 2 hours to hour 50, every 6 hours to day 7, then daily to day 30. The SDK’s comparisons at 1, 6, 12, 24 and 48 hours and 7 days need readings this close together. At 10 posts a day it takes about 1,500 requests, or 3% of Meta’s minimum daily allowance.

**What the Mac needs:** Docker Desktop set to start at sign-in, which is [off by default](https://docs.docker.com/desktop/settings-and-maintenance/settings.md), automatic sign-in after a restart, and sleep turned off.

## Which tools

The pipeline uses Dagster with Postgres in Docker Compose, decided on December 27, 2026. A simpler setup would be enough for this one job, but you want containers, a database and room for a few other jobs.

|  | Dagster + Postgres | Simple scheduler + DuckDB | Airflow |
| --- | --- | --- | --- |
| Runs as | Four containers | One script started by macOS | More services than Dagster |
| See runs and retry | Web page included | Log files only | Web page included |
| Data quality checks | Built in, and can stop later steps | Written by hand | Written by hand or with add-ons |
| Adding other jobs | Easy | Each one is set up separately | Easy |
| Dashboard reading during a run | Yes | Limited: one program writes at a time | Yes, with Postgres |
| Upkeep | Medium | Low | High |

- **Dagster** needs [three running services](https://dagster.io/docs/deployment/oss/oss-deployment-architecture): the web page, the scheduler and your code. Its [Docker guide](https://dagster.io/docs/deployment/oss/deployment-options/docker) adds Postgres as the fourth container. Version 1.13.35 supports Python 3.11 to 3.14, like the SDK.
- **One change from that guide:** it gives Dagster control of Docker on the Mac. Your jobs are small enough to run inside the code container, so I would leave that out.
- **Not tied to Dagster:** the recorder, checks and KPI steps are plain Python commands that Dagster only starts. Switching later would not mean rewriting them.
- **Where data lives:** the token, settings, raw readings and backups sit in a private folder on the Mac. Postgres keeps its live files in Docker’s own storage, which is more reliable on a Mac than a shared folder, and the nightly backup is copied to the private folder.

## Data quality checks

Once the account is confirmed, the raw reading is saved before any other check, because it cannot be taken again. A failed check then either sets the affected rows aside or flags them.

| Check | Catches | If it fails |
| --- | --- | --- |
| Right account | A token for another account | Stop before saving anything, and alert |
| Valid format and values | Missing IDs, negative counts, a change in Meta’s responses | Set the rows aside and alert |
| Missing is not zero | A stat Meta did not return | Save it as missing |
| All posts read | Some posts failed | Retry, then list the missing posts and alert |
| No duplicates | The same reading saved twice | The database rejects it |
| Up to date | No successful daily reading in the last 26 hours | Alert |
| Totals do not fall | Views or replies lower than before | Keep and flag |
| Unusual jumps | A change far outside the account’s normal range | Keep and flag |
| Known likes problem | Likes per post are too low (far below the number in the app) | Keep, mark as unreliable and leave out of engagement |
| Token end date | Renewal failed or the token ends within 14 days | Alert |

Dagster can [block later steps](https://dagster.io/docs/guides/test/asset-checks) when a check fails. Its ready-made alerts for checks are part of the paid version, so the pipeline sends its own.

A Mac that is off cannot send an alert. An outside heartbeat service closes that gap: it emails you when the daily “I ran” signal does not arrive. The signal contains no stats or token.

## Build steps

There are five steps and 25 sub-steps, about 40 to 90 minutes of Claude’s working time plus your reviews and the time spent running on the Mac.

**Same rules as the SDK:** a separate session per step, your approval before every merge, and one test script per step that saves its results to a text file.

**Size:** S is up to about 150 lines of code and tests (1–2 minutes), and M is about 150–400 lines (2–5 minutes). **Effort** is the model’s reasoning setting.

### Step 1. Start recording

Finished when the Mac saves a complete reading every day. This starts your history while the rest is built, about 7–16 minutes of work.

| Sub-step | Size | Effort |
| --- | --- | --- |
| 1.1 Set up the private repository, settings file and SDK | S | Low |
| 1.2 Build the recorder and save raw readings safely | M | High |
| 1.3 Check the account, format, values and missing posts | M | Medium |
| 1.4 Run it daily on the Mac, with catch-up after downtime | S | Medium |
| 1.5 Write the tests and test script | S | Medium |

### Step 2. Database and KPIs

Finished when the database can be rebuilt from the raw readings with no duplicates, and its KPIs match the SDK. About 10–24 minutes.

| Sub-step | Size | Effort |
| --- | --- | --- |
| 2.1 Set up the Postgres container | S | Medium |
| 2.2 Design the tables and how they change over time | M | High |
| 2.3 Load raw readings, rejecting duplicates and setting bad rows aside | M | High |
| 2.4 Build the KPI tables with the SDK | M | Medium |
| 2.5 Import the readings from step 1 and your notebooks | S | Medium |
| 2.6 Write the tests and test script | M | Medium |

### Step 3. Dagster in containers

Finished when Dagster runs every job on the Mac and no day was missed in the switch. About 8–19 minutes.

| Sub-step | Size | Effort |
| --- | --- | --- |
| 3.1 Build the containers and start them together | M | Medium |
| 3.2 Add the daily job, retries and catch-up | M | High |
| 3.3 Add the more frequent readings for new posts | M | High |
| 3.4 Switch from the step 1 schedule without a gap | S | High |
| 3.5 Write the tests and test script | S | Medium |

### Step 4. Quality checks and robustness

Finished when each planned failure is caught, reported and recovered from. About 10–24 minutes.

| Sub-step | Size | Effort |
| --- | --- | --- |
| 4.1 Add the remaining data quality checks to Dagster | M | High |
| 4.2 Send alerts, including when the Mac is off | S | Medium |
| 4.3 Check and renew the token automatically | M | High |
| 4.4 Back up nightly and test a restore | M | Medium |
| 4.5 Test failures: no network, expired token, a restart mid-run | M | High |
| 4.6 Write the test script | S | Medium |

### Step 5. Ready to rely on

Finished when it has run for seven days without help and can be rebuilt from a backup. About 4–9 minutes of work, plus the seven days.

| Sub-step | Size | Effort |
| --- | --- | --- |
| 5.1 Write the README and the guide for moving to another Mac | S | Medium |
| 5.2 Rehearse the move: rebuild everything from a backup | S | Medium |
| 5.3 Review all the code, including token safety, in a fresh session | M | High |

## Risks

- **Token renewal is untested on a real account.** A token works for 60 days. Step 4 tests renewal with you present, well before the current one ends, and keeps the old token until the new one is confirmed.
- **Docker on a Mac needs a signed-in user.** After a power cut, nothing runs until the Mac signs in and Docker starts. The heartbeat alert tells you.
- **Time the Mac is off cannot be recovered.** Catch-up records today’s totals, but the readings missed in between are shown as gaps, never estimated.

## Decisions needed

Step 1 needs only the first two. Already decided: Dagster with Postgres in Docker (December 27, 2026).

- [ ] What should the private repository be called? Recommended: `threads-pipeline`.
- [ ] May step 1 start recording before the rest is built? Recommended: yes.
- [ ] Should dbt be added for data transformation and validation? Recommended: not for now. Dagster’s asset checks cover validation, and the KPI definitions stay in the SDK.
- [ ] Where should alerts go? Recommended: email, plus an outside heartbeat service for when the Mac is off.
- [ ] Should post text be stored? Recommended: no, until the dashboard needs it.
