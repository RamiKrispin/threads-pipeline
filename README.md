# Threads pipeline

Records the stats of your own Threads account every day, and those of new posts more often, because Meta keeps no history of them. It uses the [threads-analytics SDK](https://github.com/RamiKrispin/ThreadLens/tree/main/sdk) and only reads.

It saves what Threads answers, loads it into a Postgres database and calculates KPIs. Dagster runs every job, checks the results every hour, sends alerts and takes a tested backup every night. Everything stays on your Mac.

| To | See |
|---|---|
| Set it up | [Start](#start) |
| See whether it works | [Look after it](#look-after-it) |
| Use the numbers | [Database and KPIs](#database-and-kpis) |
| Move it, or recover it from a backup | [Move to another Mac](docs/move-to-another-mac.md) |
| Know what is protected, and how | [Token and privacy](#token-and-privacy) |
| Know why it is built this way | [Proposal](docs/pipeline-proposal.md) and [design notes](docs/design-notes.md) |

## Two folders

| Folder | Holds |
|---|---|
| This repository | Code, tests and documents. No token, account name or stats |
| Private folder, `threads-pipeline-data` next to this repository | Settings, token, passwords, readings, backups, logs and an installed copy of the code |

To use another private folder, set `THREADS_PIPELINE_HOME` when you install. It can't be inside a Git repository.

## Start

Run these commands from this repository. You need a Mac, [uv](https://docs.astral.sh/uv/), [Docker Desktop](https://docs.docker.com/desktop/) and a 60-day token ([how to get one](https://github.com/RamiKrispin/ThreadLens/blob/main/sdk/docs/setup.md)).

1. Install a copy in the private folder:

   ```bash
   bash scripts/install.sh
   ```

2. Save the token and confirm the account. Add `--from-env` to take the token from `THREADS_API_KEY` instead of typing it. The variable is not needed after that:

   ```bash
   ../threads-pipeline-data/app/bin/threads-pipeline setup
   ```

3. In the settings of Docker Desktop, turn on **Start Docker Desktop when you sign in**. Without it, nothing is recorded after a restart.
4. Start everything. The first time takes a few minutes, and it ends once the first readings are in the database:

   ```bash
   ../threads-pipeline-data/app/bin/threads-pipeline dagster on
   ```

5. Choose where [alerts](#checks-and-alerts) go.

To record without Docker, use `schedule on` instead of step 4. It takes only the daily reading, with macOS. Dagster can take over later.

## Look after it

This shows what records, the last reading, missed days, the end of the token, the last backup and open problems:

```bash
../threads-pipeline-data/app/bin/threads-pipeline status
```

| When | Do |
|---|---|
| An alert arrives | It says what to do. `status` shows the same |
| The token ends within 14 days | `setup --new-token` with a new one, or [renew it](#token-renewal) |
| You updated this repository | `bash scripts/install.sh`, then `dagster on` |
| You changed `settings.toml` | Nothing. For the ports, run `dagster on` |
| The Mac moved to another time zone | `dagster on` |
| The Mac was off | Nothing. It catches up, and the missed readings are counted |

| Command | What it does |
|---|---|
| `record` | Takes a reading now |
| `setup --new-token` | Replaces the token, once the new one is confirmed to work |
| `token check` | Asks Threads whether the token works, and shows its end date |
| `schedule on`, `schedule off` | Daily recording by macOS, without Docker |
| `dagster off` | Goes back to the macOS schedule |

## What a reading holds

- **Followers** and, from 100 followers, their country, city, age and gender
- **Posts** of the last 30 days, each with its current stats
- **Account stats** of each of the last 7 full days, because Meta may revise them

A reading of new posts holds only their stats, with the time each one was planned for and how many planned readings were missed before it.

A reading is a folder in `raw/<year>/<month>/`, or in `new_posts/<year>/<month>/<day>/` for new posts:

| File | Holds |
|---|---|
| `responses.jsonl` | Every answer from Threads, saved as it arrives, without the token, paging links and post text. The links of posts contain your account name |
| `readings.json` | The same stats as rows, which the database loads |
| `run.json` | What was read, what failed, unusual values, versions and checksums |

- **Missing is not zero.** Each stat has a status, and its value is empty unless the status is `ok`.
- **Likes of single posts are far too low.** They are kept and marked with `likes_reliable: false`.
- **A folder ending in `.partial`** is a reading that was interrupted. Its answers are kept.

## When it runs

The reading is due at 09:00, which you can change in `settings.toml`. With the macOS schedule, macOS starts the recorder every hour and when you sign in, and it stops at once if the reading of the day exists. A reading missed because the Mac was off or offline is therefore taken as soon as possible. An incomplete reading is repeated up to three times a day.

A change of `daily_at` takes effect after `schedule on` is run again. Dagster uses it at once.

## Database and KPIs

Dagster starts the database, loads new readings and calculates the KPIs by itself. To add what the ThreadLens notebooks saved in `~/.threadlens`:

```bash
../threads-pipeline-data/app/bin/threads-pipeline import-notebooks
```

| Command | What it does |
|---|---|
| `database start` | Starts the database without Dagster |
| `load` | Adds new readings and calculates the KPIs again |
| `database status` | What is loaded, and how many rows were set aside |
| `database rebuild` | Builds everything again from the saved readings |
| `database stop` | Stops the database and keeps its data |
| `database backup` | Takes a backup now and tests it |
| `database restore` | Puts the latest backup in place, or the file you name. [More](#backups) |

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
| `kpis.post_milestones` | Post and age, from 1 hour to 7 days. Needs Dagster, which reads new posts often enough |
| `kpis.posts_per_week` | Week, for posts that were read |
| `kpis.account_days` | Day, with rates per 1,000 views and the 7-day average |
| `kpis.account_weeks` | Metric and full week, against the week before |
| `kpis.follower_growth` | Two readings in a row |
| `kpis.demographic_changes` | Group and two readings in a row |

The SDK calculates every KPI. The notebooks saved followers and demographics with a day but no time, so those are kept in the `readings` tables and left out of the changes.

## Dagster

Dagster records, loads and calculates by itself. It also reads new posts more often than once a day. See the runs at <http://127.0.0.1:55433>. Change the port with `web_port` in `settings.toml`.

`dagster on` leaves the macOS schedule on until Dagster has read Threads, the reading of the day is there and everything is loaded. If that does not happen, nothing is switched. `dagster off` goes back: it turns the macOS schedule on first, then stops Dagster.

| Job | When it runs |
|---|---|
| `daily` | When the reading of the day is due. After a failure it tries again an hour later |
| `new_posts` | When a new post is due, and every 15 minutes to look for new ones |
| `hourly_kpis` | Every hour. It also loads what an incomplete reading left |
| `nightly_backup` | When there is no backup since 03:15 |
| `health` | Every hour. It runs the checks below and sends the alerts |
| `old_runs` | Every night. It removes Dagster's logs after 30 days, never a reading |

| Age of a post | Read |
|---|---|
| First day | Every 15 minutes |
| To hour 50 | Every 2 hours |
| To day 7 | Every 6 hours |
| To day 30 | With the daily reading |

- **After downtime** each post is read once, and the missed readings are counted, never estimated.
- **The web page only shows.** It can't start or stop anything, because it has no password and any website that is open in your browser could send it commands. Use the commands above instead.

## Checks and alerts

These need Dagster. Once an hour, it checks the whole pipeline and shows the results with each asset on its web page.

| Alert | When |
|---|---|
| Right account | The token belongs to another account. Nothing is recorded then |
| Token | Threads rejects it, it ends within 14 days, or its renewal failed |
| Up to date | No complete daily reading in 26 hours, or no contact with Threads in 2 hours |
| All posts read | The daily reading is incomplete, or a post could not be read, after three tries |
| Everything loaded | A saved reading is not in the database after an hour |
| Valid values | Rows were set aside, a value can't be right, or a stat is no longer sent |
| KPIs | Not calculated in 3 hours, or they include the unreliable likes |
| Backup | No tested backup in 26 hours |

Some values are kept and only flagged, in the view `readings.flags`, without an alert:

- **Total fell:** a post has fewer views or replies than before.
- **Unusual day:** the views are more than 10 times the median of the 28 days before, or less than a tenth of it.
- **Unusual change:** the followers changed by more than a fifth between two readings, and by at least 50.

**Where alerts go.** Without a destination they are only in `logs/alerts.log` and in `status`. You can choose Telegram, email or both. One message is sent when a problem starts, one a day while it lasts, and one when it is over.

To use Telegram, on your phone or computer:

1. In Telegram, open [@BotFather](https://t.me/BotFather), send `/newbot` and answer its two questions. It gives you a token, which is a password for your bot.
2. Run the setup and paste the token. It stays hidden. The setup shows the link of your bot and waits up to 3 minutes for a message from you, so that it finds your chat:

   ```bash
   ../threads-pipeline-data/app/bin/threads-pipeline alerts setup
   ```

3. Send a test:

   ```bash
   ../threads-pipeline-data/app/bin/threads-pipeline alerts test
   ```

- **After an update,** run `dagster on` before `alerts setup`. Older containers don't know new settings.
- **Email:** Gmail needs an [app password](https://support.google.com/accounts/answer/185833). For a server with STARTTLS, set `mail_port = 587`.
- **Heartbeat service:** the only way to hear about a Mac that is off. Every hour its address is asked, while all is well. Set the service to alert you after a few hours of silence. The heartbeat also stops when a problem could not be sent.

No alert contains a stat, the token or the account name.

## Token renewal

A token lasts 60 days. Renewal is off until it has been tested with a real account. To renew once:

```bash
../threads-pipeline-data/app/bin/threads-pipeline token renew
```

While Dagster is on, `token` and `record` run in its container, so that they never collide with a reading.

With `renew_token = true` in `settings.toml`, it is renewed by itself from 30 days before its end. The new token is used only after it works for the same account. The old one is kept for another day, and is used again if the new one stops working.

## Backups

Dagster saves the database in `backups/` every night. Each backup is restored into a temporary database and compared, and is kept only if the content is the same. The backups of the last 14 days are kept, and the first one of each of the last 12 months.

- **To restore,** run `dagster off`, `database restore` and `dagster on`. Newer saved readings are added. The database from before is kept as `threads_before_restore`.
- **The backups are on the same Mac.** Copy the private folder to another disk as well, for example with Time Machine.

- **To prove that they work** with your own readings, run `bash scripts/rehearse_move.sh`. It builds a second database from a copy, compares it with yours and removes it.
- **To use one on another Mac,** see [Move to another Mac](docs/move-to-another-mac.md).

## Token and privacy

- **One place.** The token is only in `secrets/token` in the private folder, readable only by you. A copy that others can read is refused.
- **Never shown.** The token is not in logs, saved answers, alerts, the database, backups, Dagster or the containers' settings. Tests search for it.
- **Only to Threads.** It is sent to `graph.threads.com` over an encrypted connection, and nowhere else.
- **One container.** Of the containers, only the one that runs the jobs can read the private folder. The other containers of Dagster know the password of the database.
- **Only this computer.** The database and the web page don't answer on the network.
- **Not in this repository.** The program refuses a private folder that is inside a Git repository.
- **One private folder per Mac.** A second one can't take over the containers of the first.

If the token could have been seen by someone else, create a new one and run `setup --new-token`.

## Tests

The tests use a simulated account, need no token and never contact Threads. They need Docker Desktop, and remove the containers and databases they make. This runs all of them and ends with `RESULT: ALL PASSED`:

```bash
bash scripts/test_step_5.sh
```

`test_step_1.sh` to `test_step_4.sh` run fewer. The first needs no Docker.
