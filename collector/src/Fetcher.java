import alien.api.ServerException;
import alien.api.taskQueue.GetJDL;
import alien.api.taskQueue.GetPS;
import alien.api.taskQueue.GetTraceLog;
import alien.taskQueue.Job;

import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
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

    /**
     * How long, in seconds, a confirmation that no other fetcher is at work counts. The one that has it stops by its own
     * clock after that, whatever has become of the database, and the next one waits longer than that before it begins.
     *
     * With two primaries, each would have a lock to give. Why there is no second fetcher in that minute:
     * docs/runbooks/job-details-fetcher.md, section 2.
     */
    private static final double LEASE = 15;
    private static final double BEFORE_THE_FIRST = LEASE + 5;
    /** So many answers in a row without enough memory for them: then it is not one huge trace. */
    private static final int OUT_OF_MEMORY = 3;

    /** Something done over and over: every so many seconds, and more seldom, but at least every minute, when it takes long. */
    private static class Turn {
        final double every;
        long next = System.nanoTime();

        Turn(double every) {
            this.every = every;
        }

        boolean due() {
            return System.nanoTime() - next >= 0;
        }

        /**
         * With millions of jobs a look takes seconds. Neither this program nor the database is to spend much more than 5% of its
         * time on it. One that failed is tried again after 15 seconds.
         */
        void done(long began, boolean well) {
            long took = System.nanoTime() - began;
            next = began + Time.nanos(well ? every : Math.min(every, 15));
            if (took > 1_000_000_000L) next = Math.max(next, began + took + Math.min(20 * took, Time.nanos(60)));
        }
    }

    /** One question to the database. */
    private static final class Look extends Turn {
        final Work.Missing missing;
        final String query;

        Look(Work.Missing missing, double every, String query) {
            super(every);
            this.missing = missing;
            this.query = query;
        }
    }

    private final Map<String, String> env = System.getenv();
    private final String silent = " AND last_update < now() - interval '" + Time.millis(SILENT) + " ms' AND " + LAST_DAY;
    private final String silentSince = "SELECT job_id, extract(epoch FROM now() - last_update)::int FROM job_info WHERE ";
    /** Each has a partial index, which the chart creates. */
    private final Look[] looks = {
        new Look(new Work.Missing(Kind.JDL, false, 0), 0, "SELECT job_id, 0 FROM job_info WHERE jdl_set IS FALSE AND " + LAST_DAY),
        new Look(new Work.Missing(Kind.STATUS, true, 900), 0, silentSince + "trace_set IS FALSE" + silent),
        // Failed jobs can be started again, and end differently: Work.Missing. This one reads those of all the days in the table,
        // and the first question comes an hour after the last report.
        new Look(new Work.Missing(Kind.STATUS, false, 900), 1800, silentSince + "trace_set IS TRUE AND status IS DISTINCT FROM 'DONE'" + silent),
    };
    private final Work work = new Work(looks[0].missing, looks[1].missing, looks[2].missing);
    private final Brake brake = new Brake(number("MAX_REQUESTS_PER_SECOND"), Paths.get(need("STATE_DIR"), "stop"));
    private final Metrics metrics = new Metrics(brake);
    private final Writer writer;
    private final Rows rows = new Rows(Paths.get(need("STATE_DIR"), "traces"));
    private final String url = "jdbc:postgresql://" + need("POSTGRES_HOST") + ":" + need("POSTGRES_PORT") + "/" + need("POSTGRES_DB");
    private final Properties login = new Properties();
    private final AtomicInteger outOfMemory = new AtomicInteger(); // in a row

    private Fetcher() throws IOException {
        login.setProperty("user", need("POSTGRES_USER"));
        login.setProperty("password", need("POSTGRES_PASSWORD"));
        writer = new Writer(new Landing(url, login, 10), work, brake); // as in hold(): a database this slow ends the lease, too
    }

    private String need(String name) {
        String value = env.get(name);
        if (value == null || value.isEmpty()) throw new IllegalArgumentException(name + " is not set");
        return value;
    }

    /** Digits only, so that this program and the chart that checks the limits read the same. Else it stops here, and asks nothing. */
    private double number(String name) {
        if (!need(name).matches("\\d+(\\.\\d+)?")) throw new IllegalArgumentException(name + " is not a number: '" + need(name) + "'");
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
        double connections = number("MAX_CONNECTIONS");
        if (connections > Jalien.MOST_CONNECTIONS || connections != Math.rint(connections)) {
            throw new IllegalArgumentException(connections + " connections: 0 to " + Jalien.MOST_CONNECTIONS + " are allowed");
        }
        String server = need("JALIEN_SERVER"); // no default: nothing may reach CERN by accident
        Jalien.loadKey();
        Log.line("at most %s requests a second over %.0f connections", env.get("MAX_REQUESTS_PER_SECOND"), connections);
        metrics.serve(Integer.parseInt(need("METRICS_PORT")));
        start("hold", () -> hold(new Landing(url, login, 10)));
        start("look", () -> look(new Landing(url, login, 90)));
        start("write", writer::run);
        start("watch", () -> Jalien.watch(brake));
        for (int i = 0; i < connections && brake.limit() > 0; i++) start("fetch-" + i, () -> fetch(new Jalien(server, brake, metrics)));
    }

    interface Endless {
        void run() throws InterruptedException;
    }

    static void start(String name, Endless task) {
        new Thread(() -> {
            Pulse.beat(); // from here on it is expected to turn
            try {
                task.run();
            } catch (InterruptedException e) {
                throw new IllegalStateException(e); // nobody does that
            }
        }, name).start();
    }

    /**
     * Keeps this the only fetcher at work, so that two of them can never use the limit twice. The lock in the database
     * is not enough for that: after a failover, or when the network is cut, the database gives it to the next one while this
     * one still believes it has it. So a yes from the database counts for LEASE seconds from when it was asked, and whoever
     * gets the lock waits until any yes given before has run out.
     */
    private void hold(Landing db) throws InterruptedException {
        String said = "";
        boolean had = false;
        long from = 0;
        for (;; Pulse.sleep(Time.steady(2))) {
            long asked = System.nanoTime();
            String say;
            try {
                boolean yes = db.only();
                if (yes && !had) from = System.nanoTime() + Time.steady(BEFORE_THE_FIRST);
                if (yes) brake.lease(from, asked + Time.steady(LEASE));
                else brake.endLease();
                had = yes;
                say = yes ? "no other fetcher is at work: this one begins after " + (int) BEFORE_THE_FIRST + " seconds" : "another fetcher is at work: waiting for it to end";
            } catch (SQLException e) {
                brake.endLease();
                had = false;
                db.close();
                say = "no database, so no requests: " + e.getMessage();
            }
            if (!say.equals(said)) Log.line("%s", say);
            said = say;
        }
    }

    /** Finds out what is missing, over and over. */
    private void look(Landing db) throws InterruptedException {
        Turn lineUp = new Turn(0);
        for (;; Pulse.sleep(Time.nanos(5))) {
            if (!brake.leased()) {
                work.stop();
                continue;
            }
            for (Look look : looks) if (look.due() && brake.leased()) lookAt(look, db);
            if (!lineUp.due() || !brake.leased()) continue;
            long began = System.nanoTime();
            work.lineUp();
            metrics.looked(work.summary(), writer.waiting());
            lineUp.done(began, true);
        }
    }

    private void lookAt(Look look, Landing db) {
        long began = System.nanoTime();
        boolean well = false;
        try {
            db.read(look.query, (job, seconds) -> work.found(look.missing, began, job, seconds));
            work.foundAll(look.missing, began);
            well = true;
        } catch (SQLException e) {
            // The others go on, and this one is tried again soon: JobDetailsLooksFail counts.
            db.close();
            metrics.lookFailed();
            Log.line("a look at the database failed, %s: %s", look.query, e.getMessage());
        }
        look.done(began, well);
    }

    /** One connection to CERN: take a question, ask it, hand the answer to the writer. */
    private void fetch(Jalien cern) throws InterruptedException {
        for (;; Pulse.beat()) {
            List<Work.Job> jobs = work.next();
            if (jobs != null) fetch(jobs, cern);
            else cern.tidy();
        }
    }

    private void fetch(List<Work.Job> jobs, Jalien cern) throws InterruptedException {
        Kind kind = jobs.get(0).next;
        try {
            if (kind == Kind.STATUS) statuses(jobs, cern);
            else details(jobs, kind, cern);
            metrics.asked(kind, "ok");
            outOfMemory.set(0);
        } catch (LinkageError e) {
            throw e; // the program does not fit the image: no job is to blame, and it ends
        } catch (Rows.Nothing e) {
            metrics.asked(kind, "in_vain");
            inVain(jobs, kind, e, jobs.size() > 1, false);
        } catch (IOException | ServerException | RuntimeException | Error e) { // Error: too deep for the parser, or too large
            // One huge trace must not restart the program for ever: it is given up. A memory that stays full must.
            if (e instanceof OutOfMemoryError && outOfMemory.incrementAndGet() >= OUT_OF_MEMORY) throw (OutOfMemoryError) e;
            // Whatever CERN fails to do counts, however often for the same job. That we cannot read an answer does not.
            if (e instanceof ServerException || e instanceof IOException && !(e instanceof Jalien.NoConnection || e instanceof Jalien.Unreadable)) brake.failed();
            metrics.asked(kind, "failed");
            inVain(jobs, kind, e, true, true);
        }
    }

    private void inVain(List<Work.Job> jobs, Kind kind, Throwable why, boolean tell, boolean oneOfThem) {
        int givenUp = work.inVain(jobs, oneOfThem);
        if (!tell && givenUp == 0) return;
        Log.line("%s of %d%s: %s%s", kind.label, jobs.get(0).id, jobs.size() > 1 ? " and " + (jobs.size() - 1) + " others" : "", why,
                givenUp > 0 ? ". Giving up on " + givenUp : "");
    }

    private void details(List<Work.Job> one, Kind kind, Jalien cern) throws Rows.Nothing, IOException, ServerException, InterruptedException {
        long job = one.get(0).id;
        Object[] row = kind == Kind.JDL
                ? rows.jdl(job, cern.ask(kind, user -> new GetJDL(user, job, true)).getJDL())
                : rows.trace(job, cern.ask(kind, user -> new GetTraceLog(user, job)).getTraceLog());
        writer.write(new Writer.Answer(cern.lease(), kind, one, row, null));
    }

    private void statuses(List<Work.Job> jobs, Jalien cern) throws Rows.Nothing, IOException, ServerException, InterruptedException {
        List<Long> ids = jobs.stream().map(j -> j.id).collect(Collectors.toList());
        List<Job> answer = cern.ask(Kind.STATUS, user -> new GetPS(user, null, null, null, null, null, ids, null, ids.size())).returnPS();
        if (answer == null) answer = List.of(); // no list at all is as good as an empty one
        Map<Long, Job> known = new HashMap<>();
        for (Job job : answer) if (job.status() != null) known.put(job.queueId, job);
        known.keySet().retainAll(new HashSet<>(ids)); // nobody else's
        Map<Boolean, List<Work.Job>> listed = jobs.stream().collect(Collectors.partitioningBy(j -> known.containsKey(j.id)));
        metrics.listed(listed.get(true).size(), listed.get(false).size());
        if (listed.get(true).isEmpty() && jobs.size() > 1) throw new Rows.Nothing("CERN lists none of these jobs");
        work.notListed(listed.get(false));
        if (!listed.get(true).isEmpty()) writer.write(new Writer.Answer(cern.lease(), Kind.STATUS, listed.get(true), null, known));
    }
}
