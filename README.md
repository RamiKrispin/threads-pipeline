# Threads pipeline

Records the stats of your own Threads account every day, because Meta keeps no history of them. It uses the [threads-analytics SDK](https://github.com/RamiKrispin/ThreadLens/tree/main/sdk) and only reads.

This is step 1 of the [plan](docs/pipeline-proposal.md): a daily recorder that saves raw readings. The database, KPIs and Dagster come in later steps.

## Two folders

| Folder | Holds |
|---|---|
| This repository | Code, tests and documents. No token, account name or stats |
| Private folder, `threads-pipeline-data` next to this repository | Settings, token, readings, logs and an installed copy of the code |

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
| `readings.json` | The same stats as rows, ready for the database of step 2 |
| `run.json` | What was read, what failed, unusual values, versions and checksums |

- **Missing is not zero.** Each stat has a status, and its value is empty unless the status is `ok`.
- **Likes of single posts are far too low.** They are kept and marked with `likes_reliable: false`.
- **A folder ending in `.partial`** is a reading that was interrupted. Its answers are kept.

## When it runs

The reading is due at 09:00, which you can change in `settings.toml`. macOS starts the recorder every hour and when you sign in, and it stops at once if the reading of the day exists. A reading missed because the Mac was off or offline is therefore taken as soon as possible. An incomplete reading is repeated up to three times a day.

A change of `daily_at` takes effect after `schedule on` is run again.

## Move to another Mac

1. On the old Mac, run `schedule off`.
2. Copy the private folder, without its `app` folder, to the new Mac. It contains the token, so use a private way to copy it.
3. On the new Mac, clone this repository and follow the steps above. `setup` keeps the token and account it finds.

## Tests

The tests use a simulated account, need no token and never contact Threads:

```bash
bash scripts/test_step_1.sh
```
