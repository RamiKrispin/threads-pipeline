# Move to another Mac

Everything that can't be made again is in the private folder, `threads-pipeline-data`. Moving means copying that folder and building the rest from it. Plan about half an hour. While neither Mac records, the planned readings of new posts are missed and counted. The reading of the day is taken as soon as the new Mac runs.

Run every command from this repository.

## Before you move

This copies your readings to a temporary folder, builds a second database from them and from the latest backup, and compares both with yours. It changes nothing and never uses the token. It has to end with `THE MOVE WORKS`:

```bash
bash scripts/rehearse_move.sh
```

## On the old Mac

1. Take a last backup, and write down what `database status` shows:

   ```bash
   ../threads-pipeline-data/app/bin/threads-pipeline database backup
   ```

   ```bash
   ../threads-pipeline-data/app/bin/threads-pipeline database status
   ```

2. Stop recording. `dagster off` goes back to the macOS schedule, so that is turned off as well:

   ```bash
   ../threads-pipeline-data/app/bin/threads-pipeline dagster off
   ```

   ```bash
   ../threads-pipeline-data/app/bin/threads-pipeline schedule off
   ```

3. Pack the private folder, without the installed copy:

   ```bash
   (umask 077; tar --exclude threads-pipeline-data/app -czf ~/Desktop/threads-pipeline-data.tgz -C .. threads-pipeline-data)
   ```

4. Copy the file to the new Mac with AirDrop or a disk of your own. **It contains your token and passwords,** so don't send it by email or put it in a shared folder.

## On the new Mac

1. Install [uv](https://docs.astral.sh/uv/) and [Docker Desktop](https://docs.docker.com/desktop/), and open Docker Desktop once.
2. Set up the Mac so that it records without you:
   - Docker Desktop, General: turn on **Start Docker Desktop when you sign in**.
   - System Settings, Users & Groups: turn on automatic sign-in. It is not available with FileVault. With FileVault, sign in after every restart.
   - System Settings, Energy or Battery: prevent sleep while the display is off.
3. Clone this repository, and open a terminal in it:

   ```bash
   git clone https://github.com/RamiKrispin/threads-pipeline.git
   ```

4. Unpack the private folder next to the repository. Change the path if the file is not in Downloads:

   ```bash
   tar -xzpf ~/Downloads/threads-pipeline-data.tgz -C ..
   ```

5. Install the program, and check that it finds the token and the account. It asks nothing:

   ```bash
   bash scripts/install.sh
   ```

   ```bash
   ../threads-pipeline-data/app/bin/threads-pipeline setup
   ```

6. Build the database from the readings:

   ```bash
   ../threads-pipeline-data/app/bin/threads-pipeline database start
   ```

   ```bash
   ../threads-pipeline-data/app/bin/threads-pipeline load
   ```

7. Compare with what you wrote down. The readings and posts have to be the same, or more if the old Mac recorded in between:

   ```bash
   ../threads-pipeline-data/app/bin/threads-pipeline database status
   ```

8. Start recording, and send a test alert:

   ```bash
   ../threads-pipeline-data/app/bin/threads-pipeline dagster on
   ```

   ```bash
   ../threads-pipeline-data/app/bin/threads-pipeline alerts test
   ```

9. Restart the Mac once. After a few minutes, `status` has to show `Recorded by: Dagster`:

   ```bash
   ../threads-pipeline-data/app/bin/threads-pipeline status
   ```

## Clean up

Delete `threads-pipeline-data.tgz` on both Macs, because it contains the token. Keep the old Mac's folder until the new one has recorded for a week. Don't turn recording on there again: the two would renew the same token and send every alert twice.

After that week, remove the old database and its containers. **This can't be undone:**

```bash
docker compose -p threads-pipeline down --volumes
```

Then delete the old `threads-pipeline-data` folder.

## When the old Mac is gone

- **You have a copy of the private folder,** for example from Time Machine: put it next to the repository, without its `app` folder, and start at step 5 on the new Mac.
- **You only have a backup,** a file that ends in `.dump`: follow [Start](../README.md#start) in the README up to `setup` with a new token. Then start the database, and restore the file:

  ```bash
  ../threads-pipeline-data/app/bin/threads-pipeline database start
  ```

  ```bash
  ../threads-pipeline-data/app/bin/threads-pipeline database restore ~/Downloads/20270101T091500Z.dump
  ```

  Go on with step 8. Every number is back, but `database rebuild` then refuses to work, because the saved answers behind the older numbers are gone.
