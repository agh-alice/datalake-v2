import alien.taskQueue.JDL;
import alien.taskQueue.Job;
import lazyj.Format;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.Locale;
import java.util.stream.Collectors;

/**
 * Turns CERN's answers into the rows the collector would have written, to the last character: the
 * nightly ingest and the retention, which deletes, were built and tested on those. So the parsing is
 * the collector's (the library's JDL, the image's Trace), and texts and numbers are put into the SQL
 * the way it does it. Its escaping leaves backslashes in the stored text; that is known and expected.
 *
 * tests/test_rows.py compares the result with what the collector's own code writes.
 */
final class Rows {
    private final Path traces;

    /** @param traces an empty directory of our own, in memory */
    Rows(Path traces) throws IOException {
        this.traces = traces;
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

    /**
     * @return the INSERT for mon_jdls, or null where the collector notes the job as done without having
     *         been able to write its row
     */
    String jdl(long job, String text) throws Nothing {
        JDL jdl;
        try {
            jdl = new JDL(text);
        } catch (IOException | RuntimeException e) {
            throw new Nothing("no JDL: " + e.getMessage());
        }
        try {
            String type = (String) jdl.get("LPMJobTypeID");
            return "INSERT INTO mon_jdls (job_id, LPMJobTypeID, full_jdl) VALUES (" + job + ", " + text(type) + ", " + text(jdl.toJson()) + ")";
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** @return the INSERT for trace; the same null as above */
    String trace(long job, String text) throws Nothing, IOException {
        if (text == null || text.isEmpty()) throw new Nothing("no trace");
        Path file = traces.resolve(job / 10000 + "/" + job + ".log");
        Trace t;
        try {
            Files.createDirectories(file.getParent());
            Files.write(file, text.getBytes(StandardCharsets.UTF_8));
            t = new Trace(job);
        } catch (RuntimeException e) {
            throw new Nothing("unreadable trace: " + e);
        } finally {
            Files.deleteIfExists(file);
        }
        if (t.getFinalTimestamp() <= 0) throw new Nothing("the trace has no end yet");
        try {
            return String.format(Locale.ROOT, "INSERT INTO trace (job_id, aliEnCpuEfficiency, cpuTime, host, maxRSS, cpuEfficiency, "
                    + "finalTimestamp, masterJobID, pid, requestedCPUs, requestedTTL, runningTimestamp, savingTimestamp, "
                    + "startedTimestamp, wallTime, maxVirt, site, lastStatusChangeTimestamp) "
                    + "VALUES (%d, %f, %f, %s, %d, %s, %d, %d, %d, %d, %d, %d, %d, %d, %d, %d, %s, %d) ON CONFLICT (job_id) DO NOTHING",
                    job, t.getAliEnCpuEfficiency(), t.getCpuTime(), text(t.getHost()), t.getMaxRSS(), text(t.getCpuEfficiency()),
                    t.getFinalTimestamp(), t.getMasterJobID(), t.getPID(), t.getNumCores(), t.getRequestedTTL(), t.getRunningTimestamp(),
                    t.getSavingTimestamp(), t.getStartedTimestamp(), t.getWallTime(), t.getMaxVirt(), text(t.getSite()),
                    t.getLastStatusChangeTimestamp());
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** One UPDATE for many jobs, which leaves rows alone that say so already: the nightly reads every row that was written. */
    static String statuses(Collection<Job> jobs) {
        return "UPDATE job_info j SET status = v.status, job_submit_timestamp = v.received FROM (VALUES "
                + jobs.stream().map(j -> "(" + j.queueId + "::bigint, " + text(j.getStatusName()) + ", " + j.received + "::bigint)").collect(Collectors.joining(", "))
                + ") v (job_id, status, received) WHERE j.job_id = v.job_id AND j.status IS DISTINCT FROM 'DONE'"
                + " AND (j.status, j.job_submit_timestamp) IS DISTINCT FROM (v.status, v.received)";
    }

    private static String text(String value) {
        return value == null ? "NULL" : "'" + Format.escSQL(value) + "'";
    }
}
