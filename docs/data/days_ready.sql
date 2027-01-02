-- lake.contract.days_ready: which day of which table a program may take. A row for each UTC day since 25 December 2026
-- and table. It reads the pipeline's logbook in `landing`, because the lake's copy of it is a night late, and for
-- site_sonar that table itself, which it needs to be there.
--
-- Made once by hand, from the repository's root, and again after a change of this file:
--   hack/trino.sh --source hand/days-ready --file docs/data/days_ready.sql
-- The nightly's apply-views leaves it alone: it writes only the views of views.py's TABLE_SPECS.
--
--   day         of job_info.last_update for jobs, descriptions, traces, courses and texts; of status_time for
--               job_status_changes; of CERN's file for site_sonar. A day of tomorrow is not there.
--   ready       true: the lake has the day. false: a check found something lacking, and none since found all there
--               (never for site_sonar).
--               NULL: unknown, which is not bad. A day that was ready stays ready: what is wrong with it is on the
--               list of faults (faults.yaml). So take every ready day not done yet, never "yesterday".
--   run         the workflow that vouches: the first whose check found all there, else the last that did not
--   checked_at  when that check ended. Both NULL for site_sonar: the table does not say who brought a day.
--   missing     what was lacking, where the day is not ready; site_sonar: 'no file'
--   done_without_a_row  job_info: jobs DONE at CERN that day of which the lake has no row
--
-- A job's row and its history are spoken for by the night of the next day at the earliest; descriptions, traces,
-- courses and texts by the night after that, as the check asks about them only for jobs quiet for a day. A check
-- counts all that `landing` has, not one day of it: so any later night speaks for the day, too. "Ready" says that the
-- lake has what `landing` had, not that CERN gave us everything.
--
-- For the jobs' tables a night may speak for a day however long after it: retention deletes from `landing` only what
-- the lake holds, so what the lake lacks stays there and is asked about. Rows taken out of `landing` by hand break
-- this: they get their line in faults.yaml first.
--
-- ready = false says that something is lacking up to that day, not that this day is bad, and true does not judge the
-- contents. A day by job_info.last_update goes on moving after it is ready, as jobs run again (30 December: 800,949
-- jobs then, 785,662 on 1 January), so whoever takes day after day chooses by the history of states or sees jobs twice.
CREATE OR REPLACE VIEW lake.contract.days_ready AS
WITH
logbook AS (
  SELECT run, step, outcome, started_at, ended_at, numbers FROM landing.public.pipeline_runs
),
days AS (
  SELECT day FROM UNNEST(sequence(DATE '2026-12-25', CAST(current_timestamp AT TIME ZONE 'UTC' AS date))) AS t(day)
),
-- A run with a load is a night, by its schedule or by hand; a check alone is none. It began with its load.
nights AS (
  SELECT run, min(started_at) AS began FROM logbook WHERE step = 'run-nightly' GROUP BY run
),
-- The checks of the nights. A step that was killed has no end and no numbers: its next try counts.
checks AS (
  SELECT c.run, c.ended_at AS checked_at, c.numbers, CAST(n.began AT TIME ZONE 'UTC' AS timestamp) AS began
  FROM logbook c
  JOIN nights n ON n.run = c.run AND c.started_at >= n.began AND c.started_at < n.began + INTERVAL '1' DAY
  WHERE c.step = 'check-freshness' AND c.ended_at IS NOT NULL
),
-- `waits`: how long after a day's end the check has asked about all of it (completeness.py: DETAILS is the second day).
nightly_tables (table_name, waits) AS (
  VALUES ('job_info', INTERVAL '1' DAY), ('job_status_changes', INTERVAL '1' DAY),
         ('mon_jdls_parsed', INTERVAL '2' DAY), ('trace', INTERVAL '2' DAY), ('trace_usage', INTERVAL '2' DAY),
         ('trace_text', INTERVAL '2' DAY)
),
said AS (
  SELECT k.run, k.checked_at, k.began, t.table_name, t.waits, json_extract(k.numbers, '$.' || t.table_name) AS of_table
  FROM checks k CROSS JOIN nightly_tables t
),
-- A number that is not there was not asked. The history is counted by rows and days, the others by rows.
counted AS (
  SELECT run, checked_at, began, table_name, waits,
         CAST(coalesce(json_extract_scalar(of_table, '$.asked'),
                       json_extract_scalar(of_table, '$.rows_landing')) AS bigint) AS asked,
         CAST(json_extract_scalar(of_table, '$.missing') AS bigint) AS missing,
         CAST(json_extract_scalar(of_table, '$.older_in_lake') AS bigint) AS older_in_lake,
         CAST(json_extract_scalar(of_table, '$.days_lacking') AS bigint) AS days_lacking,
         CAST(json_extract_scalar(of_table, '$.judged') AS bigint) AS judged,
         CAST(json_extract_scalar(of_table, '$.unreadable') AS bigint) AS unreadable,
         CAST(json_extract_scalar(of_table, '$.empty') AS bigint) AS empty
  FROM said
),
verdicts AS (
  SELECT run, checked_at, table_name,
         -- The check asks about what was quiet 15 minutes before its night began (completeness.py: QUIET).
         CAST(began - INTERVAL '15' MINUTE - waits AS date) AS last_day,
         -- `landing` drops a day of the history 14 days after its end: older days such a check did not see.
         CASE WHEN table_name = 'job_status_changes' THEN CAST(began - INTERVAL '14' DAY AS date)
              ELSE DATE '2026-12-25' END AS first_day,
         -- For the descriptions the check's own limit of what says nothing (descriptions.py: RED_SHARE, RED_AT_LEAST).
         concat_ws(', ',
           'missing=' || CAST(nullif(missing, 0) AS varchar),
           'older_in_lake=' || CAST(nullif(older_in_lake, 0) AS varchar),
           'days_lacking=' || CAST(nullif(days_lacking, 0) AS varchar),
           CASE WHEN unreadable > greatest(10, 0.01 * judged) THEN 'unreadable=' || CAST(unreadable AS varchar) END,
           CASE WHEN empty > greatest(10, 0.01 * judged) THEN 'empty=' || CAST(empty AS varchar) END) AS lacking,
         coalesce(asked, 0) > 0 AND (table_name <> 'mon_jdls_parsed' OR judged IS NOT NULL) AS was_asked
  FROM counted
),
by_night AS (
  SELECT d.day, t.table_name,
         CASE WHEN count_if(v.was_asked AND v.lacking = '') > 0 THEN true
              WHEN count_if(v.lacking <> '') > 0 THEN false END AS ready,
         coalesce(min_by(v.run, v.checked_at) FILTER (WHERE v.was_asked AND v.lacking = ''),
                  max_by(v.run, v.checked_at) FILTER (WHERE v.lacking <> '')) AS run,
         coalesce(min(v.checked_at) FILTER (WHERE v.was_asked AND v.lacking = ''),
                  max(v.checked_at) FILTER (WHERE v.lacking <> '')) AS checked_at,
         CASE WHEN count_if(v.was_asked AND v.lacking = '') = 0
              THEN max_by(v.lacking, v.checked_at) FILTER (WHERE v.lacking <> '') END AS missing
  FROM days d CROSS JOIN nightly_tables t
  LEFT JOIN verdicts v ON v.table_name = t.table_name AND d.day BETWEEN v.first_day AND v.last_day
  GROUP BY d.day, t.table_name
),
-- Each check counts one day only, the last whole one before its night.
done AS (
  SELECT CAST(began - INTERVAL '15' MINUTE - INTERVAL '1' DAY AS date) AS day,
         max_by(CAST(json_extract_scalar(numbers, '$.job_info.done_without_a_row') AS bigint), checked_at) AS jobs
  FROM checks WHERE json_extract_scalar(numbers, '$.job_info.done_without_a_row') IS NOT NULL
  GROUP BY 1
),
-- Site Sonar by its own table: a file of CERN's goes in as one commit, whole or not at all (sitesonar.py), so a row
-- of a day's file says that the day is there, whatever became of other days.
sonar_files AS (
  SELECT DISTINCT CAST(from_unixtime(source_file) AT TIME ZONE 'UTC' AS date) AS day FROM lake.alice.site_sonar
),
sonar_looked AS (
  SELECT CAST(max(started_at) AT TIME ZONE 'UTC' AS timestamp) AS began
  FROM logbook WHERE step = 'run-sitesonar' AND outcome = 'ok'
),
-- No file: unknown. It is said once the day's file was due, at 23:00 UTC (sitesonar.py: DUE), and a run that started
-- since has ended ok: CERN may have made none, or it is left out (SITESONAR_SKIP), or still to be read, or it had no
-- row that the lake lacked and so left none of its day.
by_sonar AS (
  SELECT d.day,
         CASE WHEN f.day IS NOT NULL THEN true END AS ready,
         CASE WHEN f.day IS NULL AND l.began >= CAST(d.day AS timestamp) + INTERVAL '23' HOUR
              THEN 'no file' END AS missing
  FROM days d LEFT JOIN sonar_files f ON f.day = d.day CROSS JOIN sonar_looked l
)
SELECT n.day, n.table_name, n.ready, n.run, n.checked_at, n.missing, done.jobs AS done_without_a_row
FROM by_night n LEFT JOIN done ON done.day = n.day AND n.table_name = 'job_info'
UNION ALL
SELECT day, 'site_sonar', ready, CAST(NULL AS varchar), NULL, missing, CAST(NULL AS bigint) FROM by_sonar
