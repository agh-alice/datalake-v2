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
import java.util.PriorityQueue;

/**
 * What to ask next.
 *
 * The database is the only list of what is missing: every few seconds it is read again, and what it does
 * not name any more is forgotten here. So nothing gets lost in a restart or a failover, and this class only
 * remembers what has been tried, and when to try again.
 *
 * There can be millions of jobs, and passing them all takes up to a second. Meanwhile no connection may have to wait. So the
 * maps belong to the one thread that looks (found, foundAll, lineUp, summary), which passes them without the lock, and the
 * lock is only for what has become of a job, and for the lines.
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
        // volatile: read without the lock, when all jobs are passed
        volatile Kind next;
        volatile long due;
        volatile boolean asked;
        volatile boolean over; // written, or given up
        long overSince;
        long seen; // the last look that has named it
        int part = BATCH; // with how many others it may be asked about, see inVain
        int vain;
        int tries; // those of the above that count
        int goesOn;
        long usefulThen;

        Job(long id, Missing missing, boolean backlog, long since, long due) {
            this.id = id;
            this.next = missing.first;
            this.wantsTrace = missing.wantsTrace;
            this.backlog = backlog;
            this.since = since;
            this.due = due;
        }

        boolean isDue(long now) {
            return !asked && !over && due - now <= 0;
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
        private final Map<Long, Job> jobs = new HashMap<>();
        private boolean known;

        /** @param freshFor seconds after which a job counts as backlog; 0: whatever the first look finds is backlog */
        Missing(Kind first, boolean wantsTrace, double freshFor) {
            this.first = first;
            this.wantsTrace = wantsTrace;
            this.freshFor = Time.nanos(freshFor);
        }
    }

    /** Of all jobs offered the first LINE: those that have just ended first, then new ones, then the rest; always the newest first. */
    private static final class Best {
        private static final class Place {
            final long number; // of its own, because what it is made from can change meanwhile
            final Job job;

            Place(long number, Job job) {
                this.number = number;
                this.job = job;
            }
        }

        private final PriorityQueue<Place> places = new PriorityQueue<>(Comparator.comparingLong((Place p) -> p.number).reversed()); // the last one on top

        /** @param before what comes before all that: smaller first */
        void offer(Job job, Kind next, int before) {
            long number = before * 3L + (job.backlog ? 2 : next == Kind.TRACE ? 0 : 1);
            number = (number << 48) - job.id;
            if (places.size() == LINE) {
                if (number >= places.peek().number) return;
                places.poll();
            }
            places.add(new Place(number, job));
        }

        Deque<Job> inOrder() {
            Deque<Job> line = new ArrayDeque<>(places.size() + 1);
            while (!places.isEmpty()) line.addFirst(places.poll().job);
            return line;
        }
    }

    private final List<Missing> all;
    private final Map<Kind, Long> useful = new EnumMap<>(Kind.class);
    private Deque<Job> line = new ArrayDeque<>();
    private Deque<Job> statusLine = new ArrayDeque<>();
    private long lastStatuses = System.nanoTime() - Time.nanos(15);
    private int failedTogether; // status questions in a row

    Work(Missing... all) {
        this.all = Arrays.asList(all);
    }

    /** A look at the database, begun at `began`, names this job, which has been waiting for so many seconds. */
    void found(Missing missing, long began, long id, int seconds) {
        Job job = missing.jobs.get(id);
        if (job == null || job.over && lost(job, began)) {
            long waited = Math.min(seconds, 86_400) * 1_000_000_000L;
            job = new Job(id, missing, missing.freshFor > 0 ? waited > missing.freshFor : !missing.known, began - waited, began);
            missing.jobs.put(id, job);
        }
        job.seen = began;
    }

    /** Written before that look and still missing: a failover has lost it. */
    private synchronized boolean lost(Job job, long began) {
        return job.over && !job.givenUp() && job.overSince - began < 0;
    }

    /** That look is complete: what it has not named is not missing any more. */
    void foundAll(Missing missing, long began) {
        missing.jobs.values().removeIf(job -> job.seen != began);
        missing.known = true;
    }

    /**
     * Puts everything that is due into line. While this makes the new lines, the others go on taking jobs from the old ones. So
     * a place in a line is a proposal, and whoever takes a job looks again whether it still holds: ready().
     */
    void lineUp() {
        long now = System.nanoTime();
        Best due = new Best();
        Best statuses = new Best();
        for (Missing missing : all) {
            for (Job job : missing.jobs.values()) {
                if (!job.isDue(now)) continue;
                Kind next = job.next;
                if (next == Kind.STATUS) statuses.offer(job, next, job.part);
                else due.offer(job, next, 0);
            }
        }
        Deque<Job> newLine = due.inOrder();
        Deque<Job> newStatusLine = statuses.inOrder();
        synchronized (this) {
            line = newLine;
            statusLine = newStatusLine;
            notifyAll();
        }
    }

    /** Whether there is a job in front that may be asked about; those that have been, or have moved on, since the line was made are dropped. */
    private static boolean ready(Deque<Job> line, boolean status, long now) {
        for (Job job; (job = line.peek()) != null; line.poll()) if (job.isDue(now) && (job.next == Kind.STATUS) == status) return true;
        return false;
    }

    /** Nothing more is handed out until the next lineUp. */
    synchronized void stop() {
        line.clear();
        statusLine.clear();
    }

    /** The next question: one job, or up to 500 whose status is asked for together. Null if there is none at the moment. */
    synchronized List<Job> next() throws InterruptedException {
        long now = System.nanoTime();
        List<Job> question = new ArrayList<>();
        int part = ready(statusLine, true, now) ? statusLine.peek().part : 0;
        // 500 jobs are work for CERN's database: a few times a minute, also when many are waiting.
        boolean tooSoon = now - lastStatuses < Time.nanos(statusLine.size() >= BATCH ? 5 : 15);
        if (part > 0 && (part < BATCH || !tooSoon)) {
            while (question.size() < part && ready(statusLine, true, now) && statusLine.peek().part == part) question.add(statusLine.poll());
            if (part == BATCH) lastStatuses = now;
        } else if (ready(line, false, now)) {
            question.add(line.poll());
        }
        for (Job job : question) job.asked = true;
        if (!question.isEmpty()) return question;
        wait(100); // for the next lineUp, or until it is time to ask about the status again
        return null;
    }

    /** The answer about these was not written, for those where nothing has come of it. @return how many that are */
    synchronized int dropped(Collection<Job> question) {
        int dropped = 0;
        for (Job job : question) {
            if (!job.asked) continue;
            job.asked = false;
            dropped++;
        }
        return dropped;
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
            job.part = BATCH;
            job.due = System.nanoTime() + Time.nanos(60 * Math.min(60, Math.pow(2, job.goesOn++)));
        }
        useful.merge(Kind.STATUS, 1L, Long::sum);
        failedTogether = 0;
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
        for (Job job : jobs) {
            if (job.wantsTrace) traceNext(job);
            else inVain(List.of(job));
        }
    }

    /**
     * No answer, or none of any use. Asked again after 10 seconds, 80 seconds, 11 minutes and then every hour,
     * and given up after five tries. But a try counts only if a question of this kind has had a useful answer
     * since the last one: when CERN is out of order, that is not the job's fault.
     *
     * One job with an answer nobody can read spoils it for all that were asked about with it. So these are
     * asked about again at once, in parts of a fifth, which finds it in four steps; unless questions about the
     * status keep failing, whoever they are about.
     *
     * After five questions about its status in vain, a job goes on to its trace, which also says whether it has
     * ended. The status is asked for again afterwards.
     *
     * @param question the jobs that were asked about together
     * @return the number of jobs given up
     */
    synchronized int inVain(Collection<Job> question) {
        int givenUp = 0;
        boolean inParts = question.size() > 1 && ++failedTogether <= 10;
        for (Job job : question) {
            long now = useful.getOrDefault(job.next, 0L);
            if (now > job.usefulThen) job.tries++;
            job.usefulThen = now;
            job.asked = false;
            if (inParts) job.part = Math.max(1, question.size() / 5);
            job.due = System.nanoTime() + (inParts ? 0 : Time.nanos(Math.min(3600, 10 * Math.pow(8, job.vain))));
            job.vain++;
            if (job.next == Kind.STATUS && job.wantsTrace) {
                if (job.vain >= TRIES) traceNext(job);
            } else if (job.tries >= TRIES) {
                job.over = true;
                givenUp++;
            }
        }
        return givenUp;
    }

    /**
     * Jobs without all their details, still being tried or given up: {kind, backlog, given up} to {how many,
     * how long the oldest has waited, in seconds, without having been asked about even once}. Those that have
     * their details, and are only checked for a second start, do not count.
     */
    Map<List<Object>, long[]> summary() {
        Map<List<Object>, long[]> summary = new HashMap<>();
        long now = System.nanoTime();
        for (Missing missing : all) {
            for (Job job : missing.jobs.values()) {
                if (job.over && !job.givenUp() || job.next == Kind.STATUS && !job.wantsTrace) continue;
                long[] s = summary.computeIfAbsent(Arrays.asList(job.next, job.backlog, job.givenUp()), k -> new long[2]);
                s[0]++;
                if (!job.asked && job.vain == 0 && job.goesOn == 0) s[1] = Math.max(s[1], (now - job.since) / 1_000_000_000L);
            }
        }
        return summary;
    }
}
