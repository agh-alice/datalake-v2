import alien.taskQueue.JDL;
import lazyj.Format;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Turns CERN's answers into the rows the collector would have written, to the last character: the
 * nightly ingest and the retention, which deletes, were built and tested on those. So the parsing is
 * the collector's (the library's JDL, the image's Trace). It then glues the values into the SQL, with an escaping
 * that leaves backslashes in the stored text; that is known and expected, and stored() does the same to a text. Here
 * they are parameters: any ALICE user writes these texts.
 *
 * tests/test_rows.py compares the result with what the collector's own code writes.
 */
final class Rows {
    // Rows and flags in one statement. Jobs whose flag is set already, or that are gone, are left out. The first parameter
    // has all the jobs, the others the columns of those that have a row.
    static final String JDL_FLAGS = "UPDATE job_info SET jdl_set = true WHERE job_id = ANY(?) AND jdl_set IS FALSE";
    static final String TRACE_FLAGS = "UPDATE job_info SET trace_set = true WHERE job_id = ANY(?) AND trace_set IS FALSE";
    static final String JDLS = "WITH flagged AS (" + JDL_FLAGS + " RETURNING job_id) INSERT INTO mon_jdls (job_id, LPMJobTypeID, full_jdl) "
            + "SELECT v.* FROM unnest(?::bigint[], ?::text[], ?::text[]) v (job_id, type, jdl) JOIN flagged USING (job_id)";
    private static final String TRACE_COLUMNS = "job_id, aliEnCpuEfficiency, cpuTime, host, maxRSS, cpuEfficiency, finalTimestamp, masterJobID, pid, "
            + "requestedCPUs, requestedTTL, runningTimestamp, savingTimestamp, startedTimestamp, wallTime, maxVirt, site, lastStatusChangeTimestamp";
    static final String TRACES = "WITH flagged AS (" + TRACE_FLAGS + " RETURNING job_id) INSERT INTO trace (" + TRACE_COLUMNS + ") "
            + "SELECT v.* FROM unnest(?::bigint[], ?::numeric[], ?::numeric[], ?::text[], ?::bigint[], ?::text[], ?::bigint[], ?::bigint[], ?::bigint[], "
            + "?::bigint[], ?::bigint[], ?::bigint[], ?::bigint[], ?::bigint[], ?::bigint[], ?::bigint[], ?::text[], ?::bigint[]) v (" + TRACE_COLUMNS + ") "
            + "JOIN flagged USING (job_id) ON CONFLICT (job_id) DO NOTHING";
    /**
     * Leaves rows alone that say so already: the nightly reads every row that was written. A submit time of 0 replaces
     * none: whether GetPS fills it in as the collector's GetJob does, only CERN's servers can show.
     */
    static final String STATUSES = "UPDATE job_info j SET status = v.status, job_submit_timestamp = coalesce(nullif(v.received, 0), j.job_submit_timestamp, 0) "
            + "FROM unnest(?::bigint[], ?::text[], ?::bigint[]) v (job_id, status, received) WHERE j.job_id = v.job_id AND j.status IS DISTINCT FROM 'DONE' "
            + "AND (j.status, j.job_submit_timestamp) IS DISTINCT FROM (v.status, coalesce(nullif(v.received, 0), j.job_submit_timestamp, 0))";

    private final Path traces;

    /** @param traces a directory of our own, in memory; whatever a crash has left there is removed */
    Rows(Path traces) throws IOException {
        this.traces = traces;
        if (Files.exists(traces)) {
            try (Stream<Path> old = Files.walk(traces)) {
                for (Path p : old.filter(Files::isRegularFile).collect(Collectors.toList())) Files.delete(p);
            }
        }
        // The image's Trace fetches the text itself: from a file, else from a web server at CERN, else with a
        // request of its own that no brake knows about. It is given a file. With compact.sh beside it, the
        // directory counts as the real one, and the web server is never tried.
        Files.createDirectories(traces);
        Files.write(traces.resolve("compact.sh"), new byte[0]);
        System.setProperty("alien.jobs.Trace.basedir", traces.toString());
        System.setProperty("alien.jobs.Trace.url", "");
    }

    /** Thrown for an answer without the thing asked for. Perhaps there is one later. */
    static final class Nothing extends Exception {
        private static final long serialVersionUID = 1;

        Nothing(String why) {
            super(why, null, false, false);
        }
    }

    /** @return a row of mon_jdls, or null where the collector notes the job as done without having been able to write one */
    Object[] jdl(long job, String text) throws Nothing {
        JDL jdl;
        try {
            jdl = new JDL(text);
        } catch (IOException | RuntimeException e) {
            throw new Nothing("no JDL: " + e.getMessage());
        }
        try {
            String type = (String) jdl.get("LPMJobTypeID");
            return new Object[] {job, stored(type), stored(jdl.toJson())};
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** @return a row of trace; the same null as above */
    Object[] trace(long job, String text) throws Nothing {
        if (text == null || text.isEmpty()) throw new Nothing("no trace");
        Path file = traces.resolve(job / 10000 + "/" + job + ".log");
        Trace t;
        try {
            Files.createDirectories(file.getParent());
            Files.write(file, text.getBytes(StandardCharsets.UTF_8));
            try {
                t = new Trace(job);
            } catch (RuntimeException e) {
                throw new Nothing("unreadable trace: " + e);
            } finally {
                Files.delete(file);
            }
        } catch (IOException e) {
            // Our own trouble, not CERN's nor the job's. The next start clears the directory.
            Log.line("cannot use %s, ending: %s", traces, e);
            Runtime.getRuntime().halt(1);
            return null;
        }
        if (t.getFinalTimestamp() <= 0) throw new Nothing("the trace has no end yet");
        // The collector's INSERT fails on a number like Infinity.
        if (!Float.isFinite(t.getAliEnCpuEfficiency()) || !Float.isFinite(t.getCpuTime())) return null;
        return new Object[] {job, number(t.getAliEnCpuEfficiency()), number(t.getCpuTime()), stored(t.getHost()), t.getMaxRSS(), stored(t.getCpuEfficiency()),
            t.getFinalTimestamp(), t.getMasterJobID(), t.getPID(), (long) t.getNumCores(), t.getRequestedTTL(), t.getRunningTimestamp(),
            t.getSavingTimestamp(), t.getStartedTimestamp(), (long) t.getWallTime(), t.getMaxVirt(), stored(t.getSite()), t.getLastStatusChangeTimestamp()};
    }

    private static String number(float value) {
        return String.format(Locale.ROOT, "%f", value);
    }

    /** The text as PostgreSQL stores it when the collector writes it: escaped, with each pair of quotes read as one. */
    private static String stored(String value) {
        return value == null ? null : Format.escSQL(value).replace("''", "'");
    }
}
