import alien.api.taskQueue.GetJDL;
import alien.user.AliEnPrincipal;

import java.io.IOException;
import java.io.ObjectOutputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** The worst moments for a connection, one at a time. test_connections.py runs each method by its name, against the stub. */
final class Connections {
    private static final long JOB = 3_500_000_000L; // any: the stub answers about jobs it does not know, too
    private static Path dir;
    private static Brake brake;
    private static String server;

    public static void main(String[] args) throws Exception {
        dir = Path.of(args[1]);
        server = "127.0.0.1:" + args[2];
        Jalien.loadKey();
        brake = new Brake(20, dir.resolve("stop")); // 5 a second at first
        lease();
        Connections.class.getDeclaredMethod(args[0]).invoke(null);
        System.exit(0);
    }

    private static void lease() {
        brake.lease(System.nanoTime(), System.nanoTime() + 3_600_000_000_000L);
    }

    private static Jalien connection() {
        return new Jalien(server, brake, new Metrics(brake));
    }

    private static void check(boolean ok, String what) {
        if (!ok) throw new AssertionError(what);
    }

    interface Question {
        GetJDL about(AliEnPrincipal user);
    }

    private static CompletableFuture<GetJDL> ask(Jalien cern, Question question) {
        CompletableFuture<GetJDL> answer = new CompletableFuture<>();
        Thread t = new Thread(() -> {
            try {
                answer.complete(cern.ask(Kind.JDL, question::about));
            } catch (Throwable e) {
                answer.completeExceptionally(e);
            }
        });
        t.setDaemon(true);
        t.start();
        return answer;
    }

    private static GetJDL jdl(AliEnPrincipal user) {
        return new GetJDL(user, JOB, true);
    }

    private static void watch() {
        Thread t = new Thread(() -> {
            try {
                Jalien.watch(brake);
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        });
        t.setDaemon(true);
        t.start();
    }

    /** While it is being put into bytes, the program stands still for so long that the lease is over. */
    static final class StandsStill extends GetJDL {
        private static final long serialVersionUID = 1;
        private static boolean still = true;

        StandsStill(AliEnPrincipal user) {
            super(user, JOB, true);
        }

        private void writeObject(ObjectOutputStream out) throws IOException {
            if (still && brake != null) brake.endLease(); // null: the stub, writing its answer
            still = false;
            out.defaultWriteObject();
        }
    }

    static void nothingLeavesAfterTheLease() throws Exception {
        Jalien cern = connection();
        ask(cern, Connections::jdl).get(5, TimeUnit.SECONDS);
        CompletableFuture<GetJDL> answer = ask(cern, StandsStill::new);
        Thread.sleep(1000);
        check(!answer.isDone(), "asked without a lease"); // the stub answers after 45 ms
        lease();
        answer.get(5, TimeUnit.SECONDS);
    }

    /** With -Dfetcher.faster=100: a connection is closed after 6 seconds without a question, an answer has 0.6 seconds. */
    static void aQuestionThatHasJustBegunIsNotCutOff() throws Exception {
        CountDownLatch hangsUp = new CountDownLatch(1);
        PrintStream log = System.out;
        System.setOut(new PrintStream(log) {
            @Override
            public void println(String line) { // a log that takes its time, between the decision to hang up and the next step
                log.println(line);
                hangsUp.countDown();
                pause(350);
            }
        });
        Jalien cern = connection();
        ask(cern, Connections::jdl).get(5, TimeUnit.SECONDS);
        Files.createFile(dir.resolve("stop"));
        CompletableFuture<GetJDL> answer = ask(cern, Connections::jdl);
        watch();
        check(hangsUp.await(10, TimeUnit.SECONDS), "nobody hangs up on an idle connection");
        Files.delete(dir.resolve("stop"));
        answer.get(5, TimeUnit.SECONDS); // the stub takes 400 ms
    }

    private static void pause(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Hanging up at the end of the lease is our doing. It says nothing against CERN, so the next connection need not wait. */
    static void theEndOfTheLeaseIsNotHeldAgainstCern() throws Exception {
        watch();
        CompletableFuture<GetJDL> answer = ask(connection(), user -> {
            if (brake.leased() && !ended) brake.endLease(); // it is connected, and has not asked anything yet
            ended = true;
            return jdl(user);
        });
        while (!ended) Thread.sleep(1);
        Thread.sleep(500);
        lease();
        long begin = System.nanoTime();
        answer.get(5, TimeUnit.SECONDS);
        long ms = (System.nanoTime() - begin) / 1_000_000;
        check(ms < 900, "waited as after a failure, for " + ms + " ms"); // two turns and the answer; a failure costs a second more
    }

    private static volatile boolean ended;

    /** One asks and asks; the other opens a connection when the file `go` appears. Until the test ends this. */
    static void oneAsksWhileTheOtherConnects() throws Exception {
        Jalien one = connection();
        Jalien other = connection();
        CompletableFuture<GetJDL> second = null;
        for (;;) {
            ask(one, Connections::jdl).get(20, TimeUnit.SECONDS);
            if (second == null && Files.exists(dir.resolve("go"))) second = ask(other, Connections::jdl);
            if (second != null && second.isDone()) {
                second.get();
                Files.write(dir.resolve("done"), new byte[0]);
            }
        }
    }
}
