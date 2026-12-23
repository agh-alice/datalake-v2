import alien.taskQueue.JDL;
import alien.taskQueue.Job;
import lazyj.Format;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import java.util.stream.Stream;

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

    /** @return the values of a row of mon_jdls, or null where the collector notes the job as done without having been able to write one */
    String jdl(long job, String text) throws Nothing {
        JDL jdl;
        try {
            jdl = new JDL(text);
        } catch (IOException | RuntimeException e) {
            throw new Nothing("no JDL: " + e.getMessage());
        }
        try {
            String type = (String) jdl.get("LPMJobTypeID");
            return "(" + job + "::bigint, " + text(type) + ", " + text(jdl.toJson()) + ")";
        } catch (RuntimeException e) {
            return null;
        }
    }

    /** @return the values of a row of trace; the same null as above */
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
            return String.format(Locale.ROOT, "(%d::bigint, %f, %f, %s, %d, %s, %d, %d, %d, %d, %d, %d, %d, %d, %d, %d, %s, %d)",
                    job, t.getAliEnCpuEfficiency(), t.getCpuTime(), text(t.getHost()), t.getMaxRSS(), text(t.getCpuEfficiency()),
                    t.getFinalTimestamp(), t.getMasterJobID(), t.getPID(), t.getNumCores(), t.getRequestedTTL(), t.getRunningTimestamp(),
                    t.getSavingTimestamp(), t.getStartedTimestamp(), t.getWallTime(), t.getMaxVirt(), text(t.getSite()),
                    t.getLastStatusChangeTimestamp());
        } catch (RuntimeException e) {
            return null;
        }
    }

    /**
     * One statement that writes rows and sets their flags, all of them or none: the collector writes one after the
     * other, and loses a row, or writes it twice, when it stops in between. Jobs whose flag is set already, or that
     * are gone, are left out.
     *
     * @param rows what jdl() or trace() has made, by job; null for a job that gets its flag only
     */
    static String details(Kind kind, Map<Long, String> rows) {
        String flag = kind == Kind.JDL ? "jdl_set" : "trace_set";
        String flags = "UPDATE job_info j SET " + flag + " = true FROM (VALUES "
                + rows.keySet().stream().map(job -> "(" + job + "::bigint)").collect(Collectors.joining(", "))
                + ") v (job_id) WHERE j.job_id = v.job_id AND j." + flag + " IS FALSE";
        String values = rows.values().stream().filter(Objects::nonNull).collect(Collectors.joining(", "));
        if (values.isEmpty()) return flags;
        String columns = kind == Kind.JDL ? "job_id, LPMJobTypeID, full_jdl"
                : "job_id, aliEnCpuEfficiency, cpuTime, host, maxRSS, cpuEfficiency, finalTimestamp, masterJobID, pid, requestedCPUs, requestedTTL, "
                        + "runningTimestamp, savingTimestamp, startedTimestamp, wallTime, maxVirt, site, lastStatusChangeTimestamp";
        return "WITH flagged AS (" + flags + " RETURNING j.job_id) INSERT INTO " + (kind == Kind.JDL ? "mon_jdls" : "trace") + " (" + columns
                + ") SELECT v.* FROM (VALUES " + values + ") v (" + columns + ") JOIN flagged USING (job_id)"
                + (kind == Kind.JDL ? "" : " ON CONFLICT (job_id) DO NOTHING");
    }

    /** One UPDATE for many jobs, which leaves rows alone that say so already: the nightly reads every row that was written. */
    static String statuses(Collection<Job> jobs) {
        return "UPDATE job_info j SET status = v.status, job_submit_timestamp = v.received FROM (VALUES "
                + jobs.stream().map(j -> "(" + j.queueId + "::bigint, " + text(j.getStatusName()) + ", " + j.received + "::bigint)").collect(Collectors.joining(", "))
                + ") v (job_id, status, received) WHERE j.job_id = v.job_id AND j.status IS DISTINCT FROM 'DONE'"
                + " AND (j.status, j.job_submit_timestamp) IS DISTINCT FROM (v.status, v.received)";
    }

    private static String text(String value) {
        return value == null ? "NULL::text" : "'" + Format.escSQL(value) + "'::text";
    }
}
