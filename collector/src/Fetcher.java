import alien.api.ServerException;
import alien.api.taskQueue.GetJDL;
import alien.api.taskQueue.GetPS;
import alien.api.taskQueue.GetTraceLog;
import alien.taskQueue.Job;
import alien.taskQueue.JobStatus;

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

    /** One question to the database, and when to ask it again. */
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
        new Look(new Work.Missing(Kind.JDL, false, 0), 5, "SELECT job_id, 0 FROM job_info WHERE jdl_set IS FALSE AND " + LAST_DAY),
        new Look(new Work.Missing(Kind.STATUS, true, 900), 5, silentSince + "trace_set IS FALSE" + silent),
        // Failed jobs can be started again, and end differently. This reads the whole table, as each of the collector's loops did.
        new Look(new Work.Missing(Kind.STATUS, false, 900), 600, silentSince + "trace_set IS TRUE AND status IS DISTINCT FROM 'DONE'" + silent),
    };
    private final Work work = new Work(looks[0].missing, looks[1].missing, looks[2].missing);
    private final Brake brake = new Brake(number("MAX_REQUESTS_PER_SECOND"), Paths.get(need("STATE_DIR"), "stop"));
    private final Metrics metrics = new Metrics(brake);
    private final Rows rows = new Rows(Paths.get(need("STATE_DIR"), "traces"));
    private final String url = "jdbc:postgresql://" + need("POSTGRES_HOST") + ":" + need("POSTGRES_PORT") + "/" + need("POSTGRES_DB");
    private final Properties login = new Properties();
    private volatile long lastTurn = System.nanoTime();

    private Fetcher() throws IOException {
        login.setProperty("user", need("POSTGRES_USER"));
        login.setProperty("password", need("POSTGRES_PASSWORD"));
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
            new Thread(() -> fetch(new Jalien(server, brake, metrics), new Landing(url, login)), "fetch-" + i).start();
        }
        look(new Landing(url, login));
    }

    /** Finds out what is missing, over and over. */
    private void look(Landing db) throws InterruptedException {
        for (long turn = 0;; turn++) {
            try {
                boolean only = db.only();
                if (only) {
                    for (Look look : looks) lookAt(look, db);
                    work.lineUp();
                    metrics.looked(work.summary());
                } else {
                    work.stop();
                    if (turn % 12 == 0) Log.line("another fetcher is at work: waiting");
                }
                brake.open(only);
            } catch (SQLException e) {
                // Without the database there is no way to know that we are alone, nor what is missing.
                brake.open(false);
                work.stop();
                db.close();
                Log.line("no database, so no requests: %s", e.getMessage());
            }
            lastTurn = System.nanoTime();
            Thread.sleep(Time.millis(5));
        }
    }

    private void lookAt(Look look, Landing db) throws SQLException {
        long began = System.nanoTime();
        if (look.next - began > 0) return;
        List<long[]> found = new ArrayList<>();
        db.read(look.query, (job, seconds) -> found.add(new long[] {job, seconds}));
        work.found(look.missing, began, found);
        // never more than 5% of the time, however large the table has become
        long now = System.nanoTime();
        look.next = now + Math.max(Time.nanos(look.every) - (now - began), 20 * (now - began));
    }

    /** One connection to CERN and one to the database: take a question, ask it, write the answer. */
    private void fetch(Jalien cern, Landing db) {
        try {
            for (;;) {
                List<Work.Job> jobs = work.next();
                if (jobs != null) fetch(jobs, cern, db);
            }
        } catch (InterruptedException e) {
            throw new IllegalStateException(e); // nobody does that
        }
    }

    private void fetch(List<Work.Job> jobs, Jalien cern, Landing db) throws InterruptedException {
        Kind kind = jobs.get(0).next;
        try {
            db.open(); // an answer that cannot be written would be asked for again
        } catch (SQLException e) {
            work.putBack(jobs);
            Thread.sleep(Time.millis(1));
            return;
        }
        String result = "failed";
        Throwable problem = null;
        try {
            if (kind == Kind.STATUS) statuses(jobs, cern, db);
            else details(jobs.get(0), kind, cern, db);
            result = "ok";
        } catch (Rows.Nothing | SQLException e) {
            result = "in_vain";
            problem = e;
        } catch (IOException | ServerException | RuntimeException | OutOfMemoryError e) {
            brake.failed();
            problem = e;
        }
        metrics.asked(kind, result);
        if (problem == null) return;
        int givenUp = work.inVain(jobs);
        if (result.equals("failed") || givenUp > 0) {
            Log.line("%s of %d%s: %s%s", kind.label, jobs.get(0).id, jobs.size() > 1 ? " and " + (jobs.size() - 1) + " others" : "", problem,
                    givenUp > 0 ? ". Giving up on " + givenUp : "");
        }
    }

    private void details(Work.Job job, Kind kind, Jalien cern, Landing db) throws Rows.Nothing, IOException, ServerException, SQLException, InterruptedException {
        String insert = kind == Kind.JDL
                ? rows.jdl(job.id, cern.ask(kind, user -> new GetJDL(user, job.id, true)).getJDL())
                : rows.trace(job.id, cern.ask(kind, user -> new GetTraceLog(user, job.id)).getTraceLog());
        if (!db.writeDetails(kind == Kind.JDL ? "jdl_set" : "trace_set", job.id, insert)) {
            Log.line("%s of %d: noted as done without a row, as the collector does with one it cannot write", kind.label, job.id);
        }
        work.written(job);
    }

    private void statuses(List<Work.Job> jobs, Jalien cern, Landing db) throws Rows.Nothing, IOException, ServerException, SQLException, InterruptedException {
        List<Long> ids = jobs.stream().map(j -> j.id).collect(Collectors.toList());
        List<Job> answer = cern.ask(Kind.STATUS, user -> new GetPS(user, null, null, null, null, null, ids, null, ids.size())).returnPS();
        if (answer == null) throw new Rows.Nothing("no list of jobs");
        Map<Long, Job> known = new HashMap<>();
        for (Job job : answer) if (job.status() != null) known.put(job.queueId, job);
        if (!known.isEmpty()) db.write(Rows.statuses(known.values()));
        List<Work.Job> notListed = new ArrayList<>();
        for (Work.Job job : jobs) {
            Job now = known.get(job.id);
            if (now == null) notListed.add(job);
            else work.status(job, JobStatus.finalStates().contains(now.status()), now.status() == JobStatus.DONE);
        }
        work.notListed(notListed);
    }
}
