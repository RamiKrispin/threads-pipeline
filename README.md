# Threads pipeline

Records the stats of your own Threads account every day, because Meta keeps no history of them. It uses the [threads-analytics SDK](https://github.com/RamiKrispin/ThreadLens/tree/main/sdk) and only reads.

Steps 1 and 2 of the [plan](docs/pipeline-proposal.md) are built: a daily recorder that saves raw readings, and a database with KPIs. Dagster comes next. Until then, new readings are loaded with a command.

## Two folders

| Folder | Holds |
|---|---|
| This repository | Code, tests and documents. No token, account name or stats |
| Private folder, `threads-pipeline-data` next to this repository | Settings, token, database password, readings, logs and an installed copy of the code |

To use another private folder, set `THREADS_PIPELINE_HOME` when you install. It can't be inside a Git repository.

## Start recording

Run these commands from this repository. You need [uv](https://docs.astral.sh/uv/) and a 60-day token ([how to get one](https://github.com/RamiKrispin/ThreadLens/blob/main/sdk/docs/setup.md)).

1. Install a copy in the private folder:

   ```bash
   bash scripts/install.sh
   ```

2. Save the token and confirm the account. Add `--from-env` to take the token from `THREADS_API_KEY` instead of typing it:

   ```bash
   ../threads-pipeline-data/app/bin/threads-pipeline setup
   ```

3. Turn on daily recording:

   ```bash
   ../threads-pipeline-data/app/bin/threads-pipeline schedule on
   ```

| Command | What it does |
|---|---|
| `status` | Last reading, missed days and the end date of the token |
| `record` | Takes a reading now |
| `schedule off` | Stops daily recording and keeps everything recorded |
| `setup --new-token` | Replaces the token, once the new one is confirmed to work |

## What a reading holds

- **Followers** and, from 100 followers, their country, city, age and gender
- **Posts** of the last 30 days, each with its current stats
- **Account stats** of each of the last 7 full days, because Meta may revise them

A reading is a folder in `raw/<year>/<month>/`:

| File | Holds |
|---|---|
| `responses.jsonl` | Every answer from Threads, saved as it arrives, without the token, paging links, post text and username |
| `readings.json` | The same stats as rows, which the database loads |
| `run.json` | What was read, what failed, unusual values, versions and checksums |

- **Missing is not zero.** Each stat has a status, and its value is empty unless the status is `ok`.
- **Likes of single posts are far too low.** They are kept and marked with `likes_reliable: false`.
- **A folder ending in `.partial`** is a reading that was interrupted. Its answers are kept.

## When it runs

The reading is due at 09:00, which you can change in `settings.toml`. macOS starts the recorder every hour and when you sign in, and it stops at once if the reading of the day exists. A reading missed because the Mac was off or offline is therefore taken as soon as possible. An incomplete reading is repeated up to three times a day.

A change of `daily_at` takes effect after `schedule on` is run again.

## Database and KPIs

You need [Docker Desktop](https://docs.docker.com/desktop/). The recorder works without it.

1. Update the installed copy, then start the database:

   ```bash
   bash scripts/install.sh
   ```

   ```bash
   ../threads-pipeline-data/app/bin/threads-pipeline database start
   ```

2. Import what the ThreadLens notebooks saved in `~/.threadlens`. This also loads the recorder's readings:

   ```bash
   ../threads-pipeline-data/app/bin/threads-pipeline import-notebooks
   ```

3. Load new readings whenever you want to:

   ```bash
   ../threads-pipeline-data/app/bin/threads-pipeline load
   ```

| Command | What it does |
|---|---|
| `load` | Adds new readings and calculates the KPIs again |
| `database status` | What is loaded, and how many rows were set aside |
| `database rebuild` | Builds everything again from the saved readings |
| `database stop` | Stops the database and keeps its data |

- **The saved readings are the original.** The database can always be rebuilt from them. A rebuild that would lose a reading changes nothing.
- **No duplicates.** A reading is loaded whole, once, or not at all. Loading it again adds nothing.
- **Bad rows are set aside** in `readings.rows_set_aside` with the reason, and the rest is loaded.
- **Private.** Postgres answers only on this computer, on port 55432. Its password is in `secrets/database_password` in the private folder. Change the port with `database_port` in `settings.toml`.

To connect with another program, use the host `127.0.0.1`, and `threads` as the user and the database.

| KPI table | One row per |
|---|---|
| `kpis.posts` | Post, from its latest reading |
| `kpis.post_readings` | Post and reading |
| `kpis.post_comparisons` | Post and KPI, against the median of the 20 posts before it |
| `kpis.post_growth` | Post and two readings in a row |
| `kpis.post_milestones` | Post and age, from 1 hour to 7 days. Most ages are missed until step 3 reads new posts more often |
| `kpis.posts_per_week` | Week, for posts that were read |
| `kpis.account_days` | Day, with rates per 1,000 views and the 7-day average |
| `kpis.account_weeks` | Metric and full week, against the week before |
| `kpis.follower_growth` | Two readings in a row |
| `kpis.demographic_changes` | Group and two readings in a row |

The SDK calculates every KPI. The notebooks saved followers and demographics with a day but no time, so those are kept in the `readings` tables and left out of the changes.

## Move to another Mac

1. On the old Mac, run `schedule off`.
2. Copy the private folder, without its `app` folder, to the new Mac. It contains the token, so use a private way to copy it.
3. On the new Mac, clone this repository and follow the steps above. `setup` keeps the token and account it finds.
4. Run `database start` and `load`. The database is built from the readings you copied.

## Tests

The tests use a simulated account, need no token and never contact Threads:

```bash
bash scripts/test_step_1.sh
```

The tests of the database need Docker Desktop, and use a temporary database that they remove:

```bash
bash scripts/test_step_2.sh
```
