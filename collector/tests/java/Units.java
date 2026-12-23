import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;

/** Tests of single classes. test_units.py runs each method by its name, in a program of its own. */
final class Units {
    public static void main(String[] args) throws Exception {
        Units.class.getDeclaredMethod(args[0], Path.class).invoke(null, Path.of(args[1]));
        System.exit(0);
    }

    private static void check(boolean ok, String what, Object... values) {
        if (!ok) throw new AssertionError(what + " " + Arrays.toString(values));
    }

    // --- Brake. These run with -Dfetcher.faster=60: a window of 30 s is half a second.

    private static final AtomicInteger SENT = new AtomicInteger();

    private static List<Long> hammer(Brake brake, int threads, double seconds) throws Exception {
        List<Long> sent = Collections.synchronizedList(new ArrayList<>());
        SENT.set(0);
        for (int i = 0; i < threads; i++) {
            Thread t = new Thread(() -> {
                try {
                    while (true) {
                        brake.send(() -> sent.add(System.nanoTime()));
                        SENT.incrementAndGet();
                    }
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            });
            t.setDaemon(true);
            t.start();
        }
        Thread.sleep((long) (seconds * 1000));
        return new ArrayList<>(sent);
    }

    private static Brake brake(double limit, Path dir) {
        Brake brake = new Brake(limit, dir.resolve("stop"));
        brake.lease(System.nanoTime(), System.nanoTime() + 3_600_000_000_000L);
        return brake;
    }

    static void theLimitHolds(Path dir) throws Exception {
        for (int limit : new int[] {50, 120}) {
            Brake brake = brake(limit, dir);
            for (int i = 0; i < 10; i++) { // up to full speed
                Thread.sleep(510);
                brake.answered(Kind.JDL, 0.05);
            }
            check(brake.inForce() == limit, "full speed", brake.inForce());
            List<Long> sent = hammer(brake, 16, 5);
            check(sent.size() > 4.6 * limit, "it does send", sent.size());
            for (int i = limit; i < sent.size(); i++) check(sent.get(i) - sent.get(i - limit) > 1_000_000_000L, "one too many within a second, at", i);
            Files.createFile(dir.resolve("stop"));
            Thread.sleep(50);
            int before = SENT.get(); // by the 16 threads, which are still at it
            Thread.sleep(1000);
            check(SENT.get() == before, "sent after the stop", SENT.get() - before);
            Files.delete(dir.resolve("stop"));
            Thread.sleep(500);
            check(SENT.get() > before, "goes on afterwards");
            brake.endLease();
        }
    }

    static void nothingIsSentWithoutALimitOrALease(Path dir) throws Exception {
        check(hammer(brake(0, dir), 4, 0.5).isEmpty(), "sent with a limit of 0");
        for (double limit : new double[] {-1, 120.5, 500, Double.NaN, Double.POSITIVE_INFINITY}) {
            try {
                brake(limit, dir);
            } catch (IllegalArgumentException e) {
                continue;
            }
            check(false, "accepted a limit of", limit);
        }
        Brake brake = new Brake(100, dir.resolve("stop"));
        check(hammer(brake, 4, 0.3).isEmpty(), "sent before the database was asked");
        long now = System.nanoTime();
        brake.lease(now + 500_000_000L, now + 1_000_000_000L);
        Thread.sleep(400);
        check(SENT.get() == 0, "sent before the lease begins");
        Thread.sleep(400);
        int during = SENT.get();
        check(during > 0, "sent nothing during the lease");
        Thread.sleep(250);
        int end = SENT.get();
        Thread.sleep(500);
        check(SENT.get() == end, "sent after the lease, which nobody ended");
    }

    static void aThreadThatHangsIsNoticed(Path dir) throws Exception {
        Pulse.beat();
        Thread hangs = new Thread(Pulse::beat); // once, and never again
        hangs.start();
        Pulse.sleep(8_000_000_000L); // eight minutes in fast motion
        check(Pulse.allTurn(), "too early");
        Pulse.sleep(3_000_000_000L);
        check(!Pulse.allTurn(), "not noticed after eleven minutes");
    }

    static void aThreadThatHangsFromTheBeginningIsNoticed(Path dir) throws Exception {
        Fetcher.start("hangs", () -> Thread.sleep(3_600_000));
        Pulse.sleep(8_000_000_000L);
        check(Pulse.allTurn(), "too early");
        Pulse.sleep(3_000_000_000L);
        check(!Pulse.allTurn(), "not noticed after eleven minutes");
    }

    private static void window(Brake brake, int answers, double seconds, int failures) throws Exception {
        for (int i = 1; i < answers; i++) queue(brake, seconds);
        for (int i = 0; i < failures; i++) brake.failed();
        Thread.sleep(510);
        brake.answered(Kind.JDL, seconds); // the first after the end of a window judges it
    }

    private static void queue(Brake brake, double seconds) throws Exception {
        java.lang.reflect.Field times = Brake.class.getDeclaredField("times");
        times.setAccessible(true);
        @SuppressWarnings("unchecked")
        java.util.Map<Kind, List<Double>> all = (java.util.Map<Kind, List<Double>>) times.get(brake);
        all.computeIfAbsent(Kind.JDL, k -> new ArrayList<>()).add(seconds);
    }

    static void itSlowsDownByItself(Path dir) throws Exception {
        Brake brake = brake(100, dir);
        check(brake.inForce() == 25, "starts at a quarter", brake.inForce());
        for (int i = 0; i < 4; i++) window(brake, 100, 0.05, 0);
        check(brake.inForce() == 100, "never more than the limit", brake.inForce());
        window(brake, 100, 0.14, 0);
        check(brake.inForce() == 100, "less than three times as long", brake.inForce());
        window(brake, 100, 0.17, 0);
        check(brake.inForce() == 50, "more than three times as long", brake.inForce());
        window(brake, 100, 0.05, 0);
        check(brake.inForce() == 75, "back in steps", brake.inForce());
        window(brake, 100, 0.05, 0);
        window(brake, 1000, 0.05, 10);
        check(brake.inForce() == 100, "1% failures", brake.inForce());
        window(brake, 1000, 0.05, 11);
        check(brake.inForce() == 50, "more than 1%", brake.inForce());
        window(brake, 10, 0.05, 4);
        check(brake.inForce() == 75, "four failures say nothing", brake.inForce());
        window(brake, 100, 0.05, 0);
        window(brake, 5, 0.002, 0); // a few answers from a cache
        window(brake, 100, 0.05, 0);
        check(brake.inForce() == 100, "the usual ones are not slow because of that", brake.inForce());
        for (int i = 0; i < 30; i++) window(brake, 5, 0.002, 0); // for a quarter of an hour
        window(brake, 100, 0.05, 0);
        check(brake.inForce() == 100, "nor then", brake.inForce());
        for (int i = 0; i < 10; i++) window(brake, 1, 0.05, 5);
        check(brake.inForce() == 100 / 64.0, "all fail: a trickle is left, to notice when it is over", brake.inForce());
    }

    // --- Work

    private static List<long[]> rows(long... jobs) {
        List<long[]> rows = new ArrayList<>();
        for (long job : jobs) rows.add(new long[] {job, 400});
        return rows;
    }

    private static void found(Work work, Work.Missing missing, long began, List<long[]> rows) {
        for (long[] row : rows) work.found(missing, began, row[0], (int) row[1]);
        work.foundAll(missing, began);
    }

    private static List<Long> drain(Work work) throws Exception {
        List<Long> order = new ArrayList<>();
        for (List<Work.Job> q; (q = work.next()) != null;) for (Work.Job j : q) order.add(j.id);
        return order;
    }

    private static Work.Job one(Work work) throws Exception {
        List<Work.Job> question = work.next();
        check(question != null && question.size() == 1, "one job", question);
        return question.get(0);
    }

    static void jobsThatEndedThenNewOnesThenTheRest(Path dir) throws Exception {
        Work.Missing jdl = new Work.Missing(Kind.JDL, false, 0);
        Work.Missing trace = new Work.Missing(Kind.STATUS, true, 900 * 60);
        Work work = new Work(jdl, trace);
        found(work, jdl, System.nanoTime(), rows(10, 30, 20));
        work.lineUp();
        found(work, jdl, System.nanoTime(), rows(10, 30, 20, 5, 25)); // 5 and 25 are new
        List<long[]> ended = rows(4, 7);
        ended.add(new long[] {40, 80_000});
        found(work, trace, System.nanoTime(), ended);
        work.lineUp();
        List<Work.Job> statuses = work.next();
        check(statuses.size() == 3, "the statuses are asked for together", statuses.size());
        for (Work.Job job : statuses) work.status(job, true, true);
        work.lineUp();
        check(drain(work).equals(List.of(7L, 4L, 25L, 5L, 40L, 30L, 20L, 10L)), "order");
        work.lineUp();
        check(drain(work).isEmpty(), "what is being asked is not asked again");
    }

    static void ofManyTheFirstStandInLineAndInOrder(Path dir) throws Exception {
        Work.Missing jdl = new Work.Missing(Kind.JDL, false, 0);
        Work.Missing trace = new Work.Missing(Kind.STATUS, true, 900 * 60);
        Work work = new Work(jdl, trace);
        List<long[]> jobs = new ArrayList<>();
        for (long i = 0; i < 100_000; i++) jobs.add(new long[] {3_500_000_000L + i * 7919 % 100_003, i % 3 == 0 ? 400 : 80_000});
        found(work, trace, System.nanoTime(), jobs); // a third fresh, the others backlog
        found(work, jdl, System.nanoTime(), jobs.subList(0, 90_000)); // all backlog
        found(work, jdl, System.nanoTime(), jobs); // and 10,000 new ones
        List<Long> ended = new ArrayList<>();
        work.lineUp();
        for (int i = 0; i < 4; i++) {
            Thread.sleep(300); // it asks about the status now and then
            for (Work.Job job : work.next()) {
                ended.add(job.id);
                work.status(job, true, true);
            }
        }
        List<Long> fresh = new ArrayList<>();
        for (long[] job : jobs) if (job[1] == 400) fresh.add(job[0]);
        fresh.sort(Collections.reverseOrder());
        check(ended.equals(fresh.subList(0, 2000)), "the newest of those that have just ended, first");
        List<Long> added = new ArrayList<>();
        for (long[] job : jobs.subList(90_000, 100_000)) added.add(job[0]);
        added.sort(Collections.reverseOrder());
        List<Long> old = new ArrayList<>();
        for (long[] job : jobs.subList(0, 90_000)) old.add(job[0]);
        old.sort(Collections.reverseOrder());
        List<Long> expected = new ArrayList<>(ended);
        expected.addAll(added);
        expected.addAll(old);
        work.lineUp();
        List<Long> order = new ArrayList<>();
        for (List<Work.Job> q; order.size() < 20_000 && (q = work.next()) != null;) if (q.size() == 1) order.add(q.get(0).id);
        check(order.equals(expected.subList(0, 20_000)), "traces, new ones, the rest; each the newest first");
    }

    /** Jobs with a trace that have failed, newer and older ones than those that lack theirs. */
    static void whoLacksATraceIsAskedAboutFirst(Path dir) throws Exception {
        Work.Missing trace = new Work.Missing(Kind.STATUS, true, 900);
        Work.Missing checks = new Work.Missing(Kind.STATUS, false, 900);
        Work work = new Work(trace, checks);
        List<long[]> failed = new ArrayList<>();
        for (long i = 0; i < 40_000; i++) failed.add(new long[] {2 * i, 80_000});
        List<long[]> lacking = new ArrayList<>();
        for (long i = 10_000; i < 11_200; i++) lacking.add(new long[] {2 * i + 1, i % 2 == 0 ? 400 : 80_000});
        found(work, checks, System.nanoTime(), failed);
        found(work, trace, System.nanoTime(), lacking);
        work.lineUp();
        long begin = System.nanoTime();
        int[] odd = new int[5];
        for (int i = 0; i < 5; i++) {
            List<Work.Job> q;
            while ((q = work.next()) == null) check(System.nanoTime() - begin < 2_000_000_000L, "no question");
            check(q.size() == 500, "a full question", q.size());
            for (Work.Job job : q) odd[i] += (int) (job.id % 2);
        }
        check(Arrays.equals(odd, new int[] {500, 500, 200, 0, 0}), "first those that lack a trace", odd[0], odd[1], odd[2], odd[3], odd[4]);
    }

    /** An hour after its last report, then ever more seldom; and from the beginning if it has reported again. */
    static void whoOnlyFailedIsCheckedRarely(Path dir) throws Exception {
        Work.Missing checks = new Work.Missing(Kind.STATUS, false, 900);
        Work work = new Work(checks);
        long hour = Time.nanos(3600);
        int fast = 3600 / 60; // an hour in fast motion, in the database's seconds
        found(work, checks, System.nanoTime(), List.of(new long[] {1, fast + 1}, new long[] {2, fast / 2}));
        Work.Job job = null;
        for (int i = 0; i < 3; i++) {
            Thread.sleep(300); // it asks about the status now and then
            work.lineUp();
            job = one(work);
            check(job.id == 1, "only the one that has been silent for an hour");
            long now = System.nanoTime();
            work.status(job, true, false); // still failed
            double hours = (job.due - now) / (double) hour;
            check(Math.abs(hours - (2 << i)) < 0.1, "2, 4, 8 hours", hours);
            found(work, checks, System.nanoTime(), List.of(new long[] {1, fast + 1}, new long[] {2, fast / 2}));
            work.lineUp();
            check(work.next() == null, "not yet");
            job.due = System.nanoTime();
        }
        work.lineUp();
        job.due = System.nanoTime() + 100 * hour;
        found(work, checks, System.nanoTime(), List.of(new long[] {1, fast - 6})); // it has reported again, and is silent again
        work.lineUp();
        check(work.next() == null, "the hour begins again");
        Thread.sleep(6500);
        work.lineUp();
        check(one(work).id == 1, "an hour after the new report");
    }

    /** New lines are made without a pause, while eight threads take jobs from the old ones and finish them. */
    static void whileALineIsMadeNothingIsLostOrAskedTwice(Path dir) throws Exception {
        int n = 100_000;
        Work.Missing jdl = new Work.Missing(Kind.JDL, false, 0);
        Work work = new Work(jdl);
        List<long[]> jobs = new ArrayList<>();
        for (long i = 0; i < n; i++) jobs.add(new long[] {i, 0});
        AtomicIntegerArray asked = new AtomicIntegerArray(n);
        AtomicInteger written = new AtomicInteger();
        for (int i = 0; i < 8; i++) {
            Thread t = new Thread(() -> {
                try {
                    for (;;) {
                        List<Work.Job> q = work.next();
                        if (q == null) continue;
                        int times = asked.incrementAndGet((int) q.get(0).id);
                        if (times % 2 == 1 && q.get(0).id % 5 == 0) { // every fifth is not written the first time
                            work.dropped(q);
                        } else {
                            work.written(q.get(0));
                            written.incrementAndGet();
                        }
                    }
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
            });
            t.setDaemon(true);
            t.start();
        }
        found(work, jdl, System.nanoTime(), jobs);
        for (long end = System.nanoTime() + 40_000_000_000L; written.get() < n && System.nanoTime() < end;) work.lineUp();
        Thread.sleep(200);
        check(written.get() == n, "lost, or written twice", written.get());
        for (int i = 0; i < n; i++) check(asked.get(i) == (i % 5 == 0 ? 2 : 1), "job, asked how often", i, asked.get(i));
    }

    static void theDatabaseDecidesWhatIsMissing(Path dir) throws Exception {
        Work.Missing jdl = new Work.Missing(Kind.JDL, false, 0);
        Work work = new Work(jdl);
        long before = System.nanoTime();
        found(work, jdl, before, rows(1));
        work.lineUp();
        work.written(one(work));
        found(work, jdl, before, rows(1)); // a look that began before the row was written
        work.lineUp();
        check(work.next() == null, "asked twice");
        found(work, jdl, System.nanoTime(), rows(1)); // still missing afterwards: lost in a failover
        work.lineUp();
        check(one(work).id == 1, "not asked again");
        found(work, jdl, System.nanoTime(), rows());
        work.lineUp();
        check(work.summary().isEmpty() && work.next() == null, "forgotten once it is not missing any more");
    }

    static void whatIsNotWrittenIsAskedAgain(Path dir) throws Exception {
        Work.Missing jdl = new Work.Missing(Kind.JDL, false, 0);
        Work work = new Work(jdl);
        found(work, jdl, System.nanoTime(), rows(1, 2));
        work.lineUp();
        List<Work.Job> asked = List.of(one(work), one(work));
        work.written(asked.get(0)); // then the lease ends
        check(work.dropped(asked) == 1, "only the other one");
        found(work, jdl, System.nanoTime(), rows(1));
        work.lineUp();
        check(one(work).id == asked.get(1).id && work.next() == null, "the other one, once");
    }

    static void anOutageDoesNotUseUpTries(Path dir) throws Exception {
        Work.Missing jdl = new Work.Missing(Kind.JDL, false, 0);
        Work work = new Work(jdl);
        found(work, jdl, System.nanoTime(), rows(1));
        for (int i = 0; i < 9; i++) { // nobody gets an answer
            work.lineUp();
            Work.Job job = one(work);
            check(work.inVain(List.of(job), true) == 0, "given up in an outage");
            job.due = System.nanoTime();
        }
        for (int i = 1; i <= Work.TRIES; i++) { // now others do
            found(work, jdl, System.nanoTime(), rows(1, 2));
            work.lineUp();
            Work.Job other = one(work);
            Work.Job job = one(work);
            check(other.id == 2 && job.id == 1, "both", other.id, job.id);
            work.written(other);
            check(work.inVain(List.of(job), true) == (i == Work.TRIES ? 1 : 0), "given up at the fifth try, not at", i);
            job.due = System.nanoTime();
        }
        found(work, jdl, System.nanoTime(), rows(1));
        work.lineUp();
        check(work.next() == null, "asked again after giving up");
    }

    /** At the first start there may be 400,000 jobs to ask about. */
    static void aLongLineIsNoReasonToAskMoreOftenThanAFewTimesAMinute(Path dir) throws Exception {
        Work.Missing trace = new Work.Missing(Kind.STATUS, true, 0);
        Work work = new Work(trace);
        List<long[]> jobs = new ArrayList<>();
        for (long i = 1; i <= 20_000; i++) jobs.add(new long[] {i, 40_000});
        found(work, trace, System.nanoTime(), jobs);
        work.lineUp();
        int questions = 0;
        for (long end = System.nanoTime() + 1_000_000_000L; System.nanoTime() < end;) { // a minute in fast motion
            List<Work.Job> q = work.next();
            if (q == null) Thread.sleep(1);
            else questions += q.size() == 500 ? 1 : 1000;
        }
        check(questions >= 10 && questions <= 13, "questions in a minute", questions);
    }

    static void oneBadJobDoesNotHoldUpTheOthers(Path dir) throws Exception {
        for (int n : new int[] {600, 111, 7, 2}) {
            Work.Missing trace = new Work.Missing(Kind.STATUS, true, 0);
            Work work = new Work(trace);
            List<long[]> jobs = new ArrayList<>();
            for (long i = 1; i <= n; i++) jobs.add(new long[] {i, 400});
            found(work, trace, System.nanoTime(), jobs);
            int questions = 0;
            int answered = 0;
            for (long end = System.nanoTime() + 500_000_000L; System.nanoTime() < end;) { // 30 seconds in fast motion
                work.lineUp();
                List<Work.Job> q = work.next();
                if (q == null || q.get(0).next == Kind.TRACE) continue;
                questions++;
                if (q.stream().anyMatch(j -> j.id == 1)) {
                    check(work.inVain(q, true) == 0, "given up without its trace");
                } else {
                    answered += q.size();
                    for (Work.Job j : q) work.status(j, true, true);
                }
            }
            check(answered == n - 1 && questions <= 25, "jobs, answered, with how many questions", n, answered, questions);
        }
    }

    private static double secondsUntil(Work.Job job) {
        return (job.due - System.nanoTime()) * 60 / 1e9; // of the real ones, in fast motion
    }

    /** Whoever shares a question with a bad job, or is asked about while CERN answers nobody, has not used up a try. */
    static void aTryCountsOnlyWhenItIsTheJobsOwn(Path dir) throws Exception {
        Work.Missing jdl = new Work.Missing(Kind.JDL, false, 0);
        Work.Missing trace = new Work.Missing(Kind.STATUS, true, 0);
        Work work = new Work(jdl, trace);
        found(work, jdl, System.nanoTime(), rows(7, 8, 9, 10, 11, 12));
        found(work, trace, System.nanoTime(), rows(1, 2));
        work.lineUp();
        List<Work.Job> both = work.next();
        check(both.size() == 2, "together", both.size());
        for (int i = 0; i < 4; i++) work.inVain(both, true); // cut up, again and again
        Work.Job job = both.get(0);
        check(job.tries == 0 && job.next == Kind.STATUS && secondsUntil(job) <= 0, "asked again at once", job.tries, secondsUntil(job));
        for (int i = 0; i < 9; i++) { // nobody gets an answer
            work.inVain(List.of(job), true);
            double seconds = Math.min(600, 80 << i);
            check(job.next == Kind.STATUS && secondsUntil(job) > seconds - 10 && secondsUntil(job) <= seconds, "after 80 seconds, up to 10 minutes", i, secondsUntil(job));
        }
        for (int i = 1; i <= Work.TRIES; i++) { // CERN answers again, but nothing about the status
            check(job.next == Kind.STATUS, "goes on to its trace too early", i);
            work.lineUp();
            for (List<Work.Job> q; (q = work.next()) != null;) if (q.get(0).next == Kind.JDL) { work.written(q.get(0)); break; }
            work.inVain(List.of(job), true);
        }
        check(job.next == Kind.TRACE, "goes on to its trace after five tries");
        Work.Job other = both.get(1);
        for (int i = 0; i < 5; i++) work.inVain(List.of(other), false); // CERN answers, but does not list it, and there is nothing else to do
        check(other.next == Kind.TRACE, "that counts without any other answer");
    }

    /** What the metrics say: whose turn has come, who is not due, and how long the first question has been overdue. */
    static void whoStillRunsDoesNotCountAsWaiting(Path dir) throws Exception {
        Work.Missing trace = new Work.Missing(Kind.STATUS, true, 7200 * 60);
        Work work = new Work(trace);
        List<long[]> jobs = List.of(new long[] {1, 3600}, new long[] {2, 3600}, new long[] {3, 3600});
        found(work, trace, System.nanoTime(), jobs);
        check(work.summary().get(Arrays.asList(Kind.STATUS, false, Work.WAITING))[1] == 3600, "for an hour, never asked about");
        work.lineUp();
        List<Work.Job> asked = work.next();
        check(work.summary().get(Arrays.asList(Kind.STATUS, false, Work.WAITING))[0] == 3, "being asked about");
        work.status(asked.get(0), false, false); // still runs
        work.status(asked.get(1), true, true); // has ended
        work.inVain(List.of(asked.get(2)), true);
        java.util.Map<List<Object>, long[]> now = work.summary();
        check(now.get(Arrays.asList(Kind.STATUS, false, Work.LATER))[0] == 2 && !now.containsKey(Arrays.asList(Kind.STATUS, false, Work.WAITING)), "two are not due");
        long[] ended = now.get(Arrays.asList(Kind.TRACE, false, Work.WAITING));
        check(ended[0] == 1 && ended[1] == 0, "waits for its trace since CERN has said that it has ended, not since its last report", ended[0], ended[1]);
    }

    /** If CERN cannot answer questions about the status at all, cutting them up would only make more of them. */
    static void statusQuestionsThatAlwaysFailDoNotMultiply(Path dir) throws Exception {
        Work.Missing trace = new Work.Missing(Kind.STATUS, true, 0);
        Work work = new Work(trace);
        List<long[]> jobs = new ArrayList<>();
        for (long i = 1; i <= 20_000; i++) jobs.add(new long[] {i, 400});
        found(work, trace, System.nanoTime(), jobs);
        int questions = 0;
        for (long end = System.nanoTime() + 5_000_000_000L; System.nanoTime() < end;) { // five minutes in fast motion
            work.lineUp();
            List<Work.Job> q = work.next();
            if (q == null || q.get(0).next == Kind.TRACE) continue;
            questions++;
            work.inVain(q, true);
        }
        check(questions < 100, "questions in five minutes", questions);
    }

    // --- the off switch

    /** The collector's own class: whatever its loops are told to run waits behind a task that never ends. */
    static void theLoopsNeverRun(Path dir) throws Exception {
        Class<?> loops = Class.forName("JDLAndStatusFetcher");
        CollectorWithoutLoops.occupy(loops);
        AtomicInteger ran = new AtomicInteger();
        int executors = 0;
        for (java.lang.reflect.Field f : loops.getDeclaredFields()) {
            if (f.getType() != ScheduledExecutorService.class) continue;
            f.setAccessible(true);
            ((ScheduledExecutorService) f.get(null)).scheduleAtFixedRate(ran::incrementAndGet, 0, 1, TimeUnit.MILLISECONDS);
            executors++;
        }
        Thread.sleep(500);
        check(executors == 3 && ran.get() == 0, "ran", executors, ran.get());
        try {
            CollectorWithoutLoops.occupy(String.class);
        } catch (IllegalStateException e) {
            return;
        }
        check(false, "a collector without the loops we know has to be refused");
    }
}
