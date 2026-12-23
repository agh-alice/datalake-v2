import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.Deque;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * What to ask next.
 *
 * The database is the only list of what is missing: every few seconds it is read again, and what it does
 * not name any more is forgotten here. So nothing gets lost in a restart or a failover, and this class only
 * remembers what has been tried, and when to try again.
 */
final class Work {
    static final int BATCH = 500;
    static final int TRIES = 5;
    private static final int LINE = 20_000;

    static final class Job {
        final long id;
        final boolean backlog;
        final long since;
        final boolean wantsTrace;
        Kind next;
        long due;
        boolean asked;
        boolean over; // written, or given up
        long overSince;
        int tries; // that count, see inVain
        int vain;
        int goesOn;
        long usefulThen;

        Job(long id, Missing missing, boolean backlog, long since, long now) {
            this.id = id;
            this.next = missing.first;
            this.wantsTrace = missing.wantsTrace;
            this.backlog = backlog;
            this.since = since;
            this.due = now;
        }

        boolean givenUp() {
            return over && tries >= TRIES;
        }
    }

    /** The jobs one query finds, and what has become of them. */
    static final class Missing {
        private final Kind first;
        private final boolean wantsTrace;
        private final long freshFor;
        private Map<Long, Job> jobs = new HashMap<>();
        private boolean known;

        /** @param freshFor seconds after which a job counts as backlog; 0: whatever the first look finds is backlog */
        Missing(Kind first, boolean wantsTrace, double freshFor) {
            this.first = first;
            this.wantsTrace = wantsTrace;
            this.freshFor = Time.nanos(freshFor);
        }
    }

    /** Jobs that have just ended first, then new ones, then the rest; always the newest first. */
    private static final Comparator<Job> ORDER = Comparator.<Job>comparingInt(j -> j.backlog ? 2 : j.next == Kind.TRACE ? 0 : 1)
            .thenComparing(j -> j.id, Comparator.reverseOrder());

    private final List<Missing> all;
    private final Map<Kind, Long> useful = new EnumMap<>(Kind.class);
    private Deque<Job> line = new ArrayDeque<>();
    private Deque<Job> statusLine = new ArrayDeque<>();
    private long nextStatuses = System.nanoTime();

    Work(Missing... all) {
        this.all = Arrays.asList(all);
    }

    /** What a look at the database, begun at `began`, has found: jobs, and for how many seconds each has been waiting. */
    synchronized void found(Missing missing, long began, List<long[]> rows) {
        long now = System.nanoTime();
        Map<Long, Job> jobs = new HashMap<>(rows.size() * 4 / 3 + 1);
        for (long[] row : rows) {
            Job job = missing.jobs.get(row[0]);
            // Written before that look and still missing: a failover has lost it.
            boolean lost = job != null && job.over && !job.givenUp() && job.overSince < began;
            if (job == null || lost) {
                long waited = Math.min(row[1], 86_400) * 1_000_000_000L;
                job = new Job(row[0], missing, missing.freshFor > 0 ? waited > missing.freshFor : !missing.known, now - waited, now);
            }
            jobs.put(job.id, job);
        }
        missing.jobs = jobs;
        missing.known = true;
    }

    /** Puts everything that is due into line. */
    synchronized void lineUp() {
        long now = System.nanoTime();
        List<Job> due = new ArrayList<>();
        List<Job> statuses = new ArrayList<>();
        for (Missing missing : all) {
            for (Job job : missing.jobs.values()) {
                if (!job.asked && !job.over && job.due - now <= 0) (job.next == Kind.STATUS ? statuses : due).add(job);
            }
        }
        due.sort(ORDER);
        // those with the same number of tries together, see below
        statuses.sort(Comparator.<Job>comparingInt(j -> j.tries).thenComparing(ORDER));
        line = new ArrayDeque<>(due.subList(0, Math.min(LINE, due.size())));
        statusLine = new ArrayDeque<>(statuses.subList(0, Math.min(LINE, statuses.size())));
        notifyAll();
    }

    /** Nothing more is handed out until the next lineUp. */
    synchronized void stop() {
        line.clear();
        statusLine.clear();
    }

    /** The next question: one job, or up to 500 whose status is asked for together. Null if there is none at the moment. */
    synchronized List<Job> next() throws InterruptedException {
        if (line.isEmpty() && statusLine.isEmpty()) wait(200);
        long now = System.nanoTime();
        List<Job> question = new ArrayList<>();
        if (!statusLine.isEmpty() && (now - nextStatuses >= 0 || statusLine.size() >= BATCH)) {
            // One job with an answer nobody can read spoils it for all 500. So each time a question fails it is
            // asked again in parts, a fifth of the size: at the fifth try every job is asked about alone.
            int tries = statusLine.peek().tries;
            int size = (int) (BATCH / Math.pow(5, tries));
            while (!statusLine.isEmpty() && question.size() < Math.max(1, size) && statusLine.peek().tries == tries) question.add(statusLine.poll());
            nextStatuses = now + Time.nanos(15);
        } else if (!line.isEmpty()) {
            question.add(line.poll());
        }
        for (Job job : question) job.asked = true;
        return question.isEmpty() ? null : question;
    }

    /** Its row is written. */
    synchronized void written(Job job) {
        useful.merge(job.next, 1L, Long::sum);
        job.asked = false;
        job.over = true;
        job.overSince = System.nanoTime();
        job.tries = 0; // over with tries left means written, see givenUp
    }

    /**
     * Its status is written. If it has ended, the trace is next. If not, or if it failed and may be started
     * again, its status is asked for again after 1, 2, 4 minutes and so on, then every hour.
     */
    synchronized void status(Job job, boolean ended, boolean done) {
        if (ended && job.wantsTrace) {
            traceNext(job);
        } else if (done) {
            written(job);
        } else {
            job.asked = false;
            job.tries = 0;
            job.vain = 0;
            job.due = System.nanoTime() + Time.nanos(60 * Math.min(60, Math.pow(2, job.goesOn++)));
        }
        useful.merge(Kind.STATUS, 1L, Long::sum);
    }

    private static void traceNext(Job job) {
        job.next = Kind.TRACE;
        job.asked = false;
        job.tries = 0;
        job.vain = 0;
        job.usefulThen = 0;
        job.due = System.nanoTime();
    }

    /** CERN does not list these any more. What they have left is a trace, and that says itself whether they have ended. */
    synchronized void notListed(Collection<Job> jobs) {
        List<Job> known = new ArrayList<>();
        for (Job job : jobs) {
            if (job.wantsTrace) traceNext(job);
            else known.add(job);
        }
        inVain(known);
    }

    /**
     * No answer, or none of any use. Tried again after 1, 4 and 16 minutes, then every hour, and given up
     * after five tries; a job without a readable status still gets its trace. But a try counts only if a
     * question of this kind has had a useful answer since the last one: when CERN is out of order, that is
     * not the job's fault.
     *
     * @return the number of jobs given up
     */
    synchronized int inVain(Collection<Job> jobs) {
        int givenUp = 0;
        for (Job job : jobs) {
            long now = useful.getOrDefault(job.next, 0L);
            if (now > job.usefulThen) job.tries++;
            job.usefulThen = now;
            job.asked = false;
            job.due = System.nanoTime() + Time.nanos(60 * Math.min(60, Math.pow(4, job.vain++)));
            if (job.tries < TRIES) continue;
            if (job.next == Kind.STATUS && job.wantsTrace) {
                traceNext(job);
            } else {
                job.over = true;
                givenUp++;
            }
        }
        return givenUp;
    }

    /** Not asked after all. */
    synchronized void putBack(Collection<Job> jobs) {
        for (Job job : jobs) job.asked = false;
    }

    /**
     * Jobs without all their details, still being tried or given up: {kind, backlog, given up} to {how many,
     * longest wait in seconds}. Those that have them, and are only checked for a second start, do not count.
     */
    synchronized Map<List<Object>, long[]> summary() {
        Map<List<Object>, long[]> summary = new HashMap<>();
        long now = System.nanoTime();
        for (Missing missing : all) {
            for (Job job : missing.jobs.values()) {
                if (job.over && !job.givenUp() || job.next == Kind.STATUS && !job.wantsTrace) continue;
                long[] s = summary.computeIfAbsent(Arrays.asList(job.next, job.backlog, job.givenUp()), k -> new long[2]);
                s[0]++;
                s[1] = Math.max(s[1], (now - job.since) / 1_000_000_000L);
            }
        }
        return summary;
    }
}
