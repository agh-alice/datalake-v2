import alien.api.ServerException;
import alien.api.taskQueue.GetJDL;
import alien.api.taskQueue.GetPS;
import alien.api.taskQueue.GetTraceLog;
import alien.taskQueue.Job;

import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Collectors;

/**
 * Asks CERN's JAliEn for the details of the jobs the collector has recorded, over several connections:
 * the JDL of every new job, the status of jobs that have gone silent, the trace of those that have ended.
 * It takes the place of the collector's own three loops and writes the same rows.
 * docs/runbooks/job-details-fetcher.md says how to run it.
 *
 * Its classes have no package because the image's Trace has none, and Java cannot import that from one.
 */
final class Fetcher {
    /**
     * The collector's own limit. The nightly ingest counts on it: after a failover it reads the jobs of the
     * last days again, by `last_update`, which for the same reason is never written here.
     */
    private static final String LAST_DAY = "last_update > now() - '1 day'::interval";
    /** Running jobs mostly report every two minutes. */
    private static final double SILENT = 300;

    /** One question to the database, asked at every look, or not more often than every so many seconds. */
    private static final class Look {
        final Work.Missing missing;
        final double every;
        final String query;
        long next = System.nanoTime();

        Look(Work.Missing missing, double every, String query) {
            this.missing = missing;
            this.every = every;
            this.query = query;
        }
    }

    private final Map<String, String> env = System.getenv();
    private final String silent = " AND last_update < now() - interval '" + Time.millis(SILENT) + " ms' AND " + LAST_DAY;
    private final String silentSince = "SELECT job_id, extract(epoch FROM now() - last_update)::int FROM job_info WHERE ";
    /** The first two use the partial indexes the chart creates. */
    private final Look[] looks = {
        new Look(new Work.Missing(Kind.JDL, false, 0), 0, "SELECT job_id, 0 FROM job_info WHERE jdl_set IS FALSE AND " + LAST_DAY),
        new Look(new Work.Missing(Kind.STATUS, true, 900), 0, silentSince + "trace_set IS FALSE" + silent),
        // Failed jobs can be started again, and end differently. This reads the whole table, as each of the collector's loops did.
        new Look(new Work.Missing(Kind.STATUS, false, 900), 600, silentSince + "trace_set IS TRUE AND status IS DISTINCT FROM 'DONE'" + silent),
    };
    private final Work work = new Work(looks[0].missing, looks[1].missing, looks[2].missing);
    private final Brake brake = new Brake(number("MAX_REQUESTS_PER_SECOND"), Paths.get(need("STATE_DIR"), "stop"));
    private final Metrics metrics = new Metrics(brake);
    private final Writer writer;
    private final Rows rows = new Rows(Paths.get(need("STATE_DIR"), "traces"));
    private final String url = "jdbc:postgresql://" + need("POSTGRES_HOST") + ":" + need("POSTGRES_PORT") + "/" + need("POSTGRES_DB");
    private final Properties login = new Properties();
    private volatile long lastTurn = System.nanoTime();

    private Fetcher() throws IOException {
        login.setProperty("user", need("POSTGRES_USER"));
        login.setProperty("password", need("POSTGRES_PASSWORD"));
        writer = new Writer(new Landing(url, login), work);
    }

    private String need(String name) {
        String value = env.get(name);
        if (value == null || value.isEmpty()) throw new IllegalArgumentException(name + " is not set");
        return value;
    }

    /** Not a number: the program stops here, and asks nothing. */
    private double number(String name) {
        return Double.parseDouble(need(name));
    }

    public static void main(String[] args) throws Exception {
        // A thread that dies unexpectedly would leave a program that looks alive and does nothing.
        Thread.setDefaultUncaughtExceptionHandler((thread, e) -> {
            e.printStackTrace();
            Runtime.getRuntime().halt(1);
        });
        Logger.getLogger("").setLevel(Level.WARNING); // the library and Trace write job details at INFO
        new Fetcher().run();
    }

    private void run() throws Exception {
        int connections = (int) number("MAX_CONNECTIONS");
        String server = need("JALIEN_SERVER"); // no default: nothing may reach CERN by accident
        Jalien.loadKey();
        Log.line("at most %s requests a second over %d connections", env.get("MAX_REQUESTS_PER_SECOND"), connections);
        metrics.serve(Integer.parseInt(need("METRICS_PORT")), () -> System.nanoTime() - lastTurn < 300_000_000_000L);
        for (int i = 0; i < connections && brake.limit() > 0; i++) {
            new Thread(() -> fetch(new Jalien(server, brake, metrics)), "fetch-" + i).start();
        }
        new Thread(writer, "write").start();
        look(new Landing(url, login));
    }

    /** Finds out what is missing, over and over. */
    private void look(Landing db) throws InterruptedException {
        boolean waiting = false;
        long nextLooks = System.nanoTime();
        for (;; Thread.sleep(Time.millis(5))) {
            try {
                long began = System.nanoTime();
                boolean only = db.only();
                if (only && began - nextLooks >= 0) {
                    for (Look look : looks) lookAt(look, db);
                    work.lineUp();
                    metrics.looked(work.summary(), writer.waiting());
                    // With millions of jobs a look takes seconds. Then more seldom, so that neither this program nor
                    // the database spends more than 5% of its time on it; there is enough in line meanwhile.
                    long now = System.nanoTime();
                    nextLooks = now - began > 1_000_000_000L ? now + 20 * (now - began) : now;
                }
                if (!only) {
                    work.stop();
                    if (!waiting) Log.line("another fetcher is at work: waiting for it to end");
                }
                waiting = !only;
                brake.open(only);
            } catch (SQLException e) {
                // Without the database there is no way to know that we are alone, nor what is missing.
                brake.open(false);
                work.stop();
                db.close();
                nextLooks = System.nanoTime();
                Log.line("no database, so no requests: %s", e.getMessage());
            }
            lastTurn = System.nanoTime();
        }
    }

    private void lookAt(Look look, Landing db) throws SQLException {
        long began = System.nanoTime();
        if (look.next - began > 0) return;
        List<long[]> found = new ArrayList<>();
        db.read(look.query, (job, seconds) -> found.add(new long[] {job, seconds}));
        work.found(look.missing, began, found);
        look.next = began + Time.nanos(look.every);
    }

    /** One connection to CERN: take a question, ask it, hand the answer to the writer. */
    private void fetch(Jalien cern) {
        try {
            for (;;) {
                List<Work.Job> jobs = work.next();
                if (jobs != null) fetch(jobs, cern);
            }
        } catch (InterruptedException e) {
            throw new IllegalStateException(e); // nobody does that
        }
    }

    private void fetch(List<Work.Job> jobs, Jalien cern) throws InterruptedException {
        Kind kind = jobs.get(0).next;
        try {
            if (kind == Kind.STATUS) statuses(jobs, cern);
            else details(jobs, kind, cern);
            metrics.asked(kind, "ok");
        } catch (Rows.Nothing e) {
            metrics.asked(kind, "in_vain");
            inVain(jobs, kind, e, false);
        } catch (IOException | ServerException | RuntimeException | Error e) { // Error: too large, or too deep for the parser
            // The second failure of the same job says something about the job, not about CERN.
            if (!(e instanceof Jalien.NoConnection) && !jobs.get(0).failedBefore()) brake.failed();
            metrics.asked(kind, "failed");
            inVain(jobs, kind, e, true);
        }
    }

    private void inVain(List<Work.Job> jobs, Kind kind, Throwable why, boolean tell) {
        int givenUp = work.inVain(jobs);
        if (!tell && givenUp == 0) return;
        Log.line("%s of %d%s: %s%s", kind.label, jobs.get(0).id, jobs.size() > 1 ? " and " + (jobs.size() - 1) + " others" : "", why,
                givenUp > 0 ? ". Giving up on " + givenUp : "");
    }

    private void details(List<Work.Job> one, Kind kind, Jalien cern) throws Rows.Nothing, IOException, ServerException, InterruptedException {
        long job = one.get(0).id;
        String row = kind == Kind.JDL
                ? rows.jdl(job, cern.ask(kind, user -> new GetJDL(user, job, true)).getJDL())
                : rows.trace(job, cern.ask(kind, user -> new GetTraceLog(user, job)).getTraceLog());
        writer.write(new Writer.Answer(kind, one, row, null));
    }

    private void statuses(List<Work.Job> jobs, Jalien cern) throws Rows.Nothing, IOException, ServerException, InterruptedException {
        List<Long> ids = jobs.stream().map(j -> j.id).collect(Collectors.toList());
        List<Job> answer = cern.ask(Kind.STATUS, user -> new GetPS(user, null, null, null, null, null, ids, null, ids.size())).returnPS();
        if (answer == null) throw new Rows.Nothing("no list of jobs");
        Map<Long, Job> known = new HashMap<>();
        for (Job job : answer) if (job.status() != null) known.put(job.queueId, job);
        Map<Boolean, List<Work.Job>> listed = jobs.stream().collect(Collectors.partitioningBy(j -> known.containsKey(j.id)));
        work.notListed(listed.get(false));
        if (!listed.get(true).isEmpty()) writer.write(new Writer.Answer(Kind.STATUS, listed.get(true), null, known));
    }
}
