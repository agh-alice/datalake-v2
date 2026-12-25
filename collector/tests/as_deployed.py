"""What these tests took from the chart templates while those were in this repository, as of 2026-12-25. The chart is in
https://github.com/agh-alice/cern-jobs-collector now, and the same tests read it there."""

from __future__ import annotations

HEAP = "-Xmx2g"
LIMIT_MB = 3 * 1024
TRACES_MB = 600
#: how the container `watch` finds out that MLClient still writes
PROBE = "select exists (select from (select last_update from job_info order by job_id desc limit 100000) newest where last_update > now() - interval '10 s')"
