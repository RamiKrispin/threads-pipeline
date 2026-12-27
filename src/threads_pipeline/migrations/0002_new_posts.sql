-- The more frequent readings of new posts.

alter table readings.runs drop constraint runs_source_check;
alter table readings.runs add constraint runs_source_check
    check (source in ('recorder', 'new_posts', 'notebooks'));

alter table readings.post_readings
    add column planned_for timestamptz, -- empty for a daily reading
    add column missed_before integer check (missed_before >= 0); -- planned readings not taken
                                                                 -- since the one before
