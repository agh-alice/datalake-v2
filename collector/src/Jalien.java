import alien.api.Request;
import alien.api.ServerException;
import alien.catalogue.access.AuthorizationFactory;
import alien.user.AliEnPrincipal;
import alien.user.JAKeyStore;

import java.io.Closeable;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;

/**
 * One connection to JAliEn, used by one thread. The library's own client has a single one per
 * program, behind a lock; this speaks the same protocol with the library's requests, keys and
 * identity: TLS, then Java objects, one question and one answer at a time.
 *
 * Whatever goes wrong, the connection is closed and the next question opens another: after an
 * error nobody knows where in the stream the next answer would begin.
 *
 * A thread of its own (watch) hangs up on whatever takes too long: Java's timeouts are for one read, and there is none
 * for writing, so a server that sends a byte now and then could hold a connection for ever. It also hangs up on
 * everything when the lease ends, before another fetcher may begin.
 */
final class Jalien implements Closeable {
    static final AtomicInteger OPEN = new AtomicInteger();
    /** The most CERN has been told of. More needs their answer, and then another version of this program. */
    static final int MOST_CONNECTIONS = 8;

    private static final long TO_CONNECT = Time.steady(20);
    private static final long TO_WRITE = Time.steady(10);
    private static final long TO_ANSWER = Time.nanos(60);
    /** CERN drops a connection nobody has used for 15 minutes. */
    private static final long IDLE = Time.nanos(300);
    /** Traces have some 5 KB. One that would not fit in memory must not take the program down. */
    static final long LARGEST_ANSWER = 64L << 20;
    /** Java's object streams keep everything they have read, at both ends, until the connection closes. */
    static final long ENOUGH_READ = 32L << 20;

    // Shared by all connections. Only one is being opened at any time, and after one
    // that failed, or never gave an answer, the next attempt, whoever makes it, waits longer and longer: a
    // connection costs CERN more than a request.
    private static final ReentrantLock CONNECTING = new ReentrantLock();
    private static final Set<Jalien> ALL = ConcurrentHashMap.newKeySet();
    private static SSLSocketFactory tls;
    private static volatile AliEnPrincipal user;
    private static final AtomicInteger WASTED = new AtomicInteger();
    private static volatile long nextAttempt = System.nanoTime();

    private final String host;
    private final int port;
    private final Brake brake;
    private final Metrics metrics;

    // for watch(); the bare connection, because closing it never waits, as closing TLS can
    private volatile Socket plain;
    private volatile long deadline;
    private SSLSocket socket;
    private ObjectOutputStream out;
    private ObjectInputStream in;
    private Counted read;
    private long lastUsed;
    private boolean hasAnswered;

    Jalien(String server, Brake brake, Metrics metrics) {
        int colon = server.lastIndexOf(':');
        this.host = server.substring(0, colon);
        this.port = Integer.parseInt(server.substring(colon + 1));
        this.brake = brake;
        this.metrics = metrics;
        ALL.add(this);
    }

    /** Never returns. */
    static void watch(Brake brake) throws InterruptedException {
        for (;; Thread.sleep(50)) {
            Pulse.beat();
            for (Jalien connection : ALL) {
                Socket s = connection.plain;
                if (s == null || s.isClosed()) continue;
                boolean late = System.nanoTime() - connection.deadline > 0;
                if (!late && brake.leased()) continue;
                if (late) Log.line("hanging up: a connection took too long, or nobody has used it for long");
                hangUp(s);
            }
        }
    }

    private static void hangUp(Socket s) {
        try {
            s.close();
        } catch (IOException e) {
            // it is gone either way
        }
    }

    private void within(long nanos) {
        deadline = System.nanoTime() + nanos;
    }

    static final class NoConnection extends IOException {
        private static final long serialVersionUID = 1;

        NoConnection(Exception why) {
            super("no connection to CERN: " + why, why);
        }
    }

    /** An answer that this program cannot read: that says nothing about CERN's health. */
    static final class Unreadable extends IOException {
        private static final long serialVersionUID = 1;

        Unreadable(Exception why) {
            super("unreadable answer: " + why, why);
        }
    }

    /** The connection was closed here while it was waiting for its turn. */
    private static final class Closed extends IOException {
        private static final long serialVersionUID = 1;
    }

    /** Reads the grid key (the library takes its passphrase from standard input). Contacts nobody. */
    static synchronized void loadKey() throws GeneralSecurityException {
        if (JAKeyStore.getKeyStore() == null || JAKeyStore.getKeyStore().getCertificateChain("User.cert") == null) {
            throw new GeneralSecurityException("the grid certificate or its key cannot be read, or has expired");
        }
        KeyManagerFactory keys = KeyManagerFactory.getInstance("SunX509");
        keys.init(JAKeyStore.getKeyStore(), JAKeyStore.pass);
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(keys.getKeyManagers(), JAKeyStore.trusts, new SecureRandom());
        tls = context.getSocketFactory();
    }

    /** Asks, and returns the answer: the same object, filled in by CERN. */
    <T extends Request> T ask(Kind kind, Function<AliEnPrincipal, T> question) throws IOException, ServerException, InterruptedException {
        for (;;) {
            Object answer = null;
            try {
                if (socket != null && (read.total > ENOUGH_READ || System.nanoTime() - lastUsed > IDLE)) close();
                if (socket == null) connect();
                T request = question.apply(user);
                answer = ask(kind, request);
                @SuppressWarnings("unchecked")
                T same = (T) answer;
                if (same.getException() != null) throw same.getException();
                return same;
            } catch (Closed e) {
                // with a new connection, then
            } finally {
                if (answer == null) close();
            }
        }
    }

    private Object ask(Kind kind, Request request) throws IOException, InterruptedException {
        long[] sent = new long[1];
        brake.send(() -> {
            if (plain.isClosed()) throw new Closed();
            within(TO_WRITE);
            out.writeUnshared(request);
            out.flush();
            sent[0] = System.nanoTime();
            within(TO_ANSWER);
        });
        read.sinceQuestion = 0;
        Object answer;
        try {
            answer = in.readObject();
        } catch (ClassNotFoundException | RuntimeException | ObjectStreamException e) {
            throw new Unreadable(e);
        }
        within(2 * IDLE);
        lastUsed = System.nanoTime();
        double seconds = (lastUsed - sent[0]) / 1e9;
        if (answer == null || answer.getClass() != request.getClass() || !((Request) answer).getRequestID().equals(request.getRequestID())) {
            throw new IOException("the answer is not to the question");
        }
        if (!hasAnswered) WASTED.set(0);
        hasAnswered = true;
        brake.answered(kind, seconds);
        metrics.answerTook(kind, seconds);
        return answer;
    }

    private void connect() throws IOException, InterruptedException {
        Pulse.lock(CONNECTING);
        try {
            for (long wait; (wait = nextAttempt - System.nanoTime()) > 0;) Pulse.sleep(Math.min(wait, 1_000_000_000L));
            // The library asks CERN's LDAP who we are when the first request is created, and again for
            // every request until it has got an answer. So no request is created before that.
            if (user == null) {
                brake.send(() -> { });
                user = AuthorizationFactory.getDefaultUser();
                if (user == null) throw new IOException("CERN's LDAP did not say whose certificate this is");
            }
            InetAddress[] addresses = InetAddress.getAllByName(host);
            InetAddress address = addresses[ThreadLocalRandom.current().nextInt(addresses.length)];
            brake.send(() -> { });
            open(address);
            metrics.asked(Kind.CONNECT, "ok");
        } catch (IOException | RuntimeException e) {
            close();
            wasted();
            metrics.asked(Kind.CONNECT, "failed");
            brake.failed();
            throw new NoConnection(e);
        } finally {
            CONNECTING.unlock();
        }
    }

    private static void wasted() {
        nextAttempt = System.nanoTime() + Time.nanos(Math.min(300, 1 << Math.min(WASTED.getAndIncrement(), 10)));
    }

    private void open(InetAddress address) throws IOException {
        within(TO_CONNECT);
        Socket s = new Socket();
        plain = s;
        OPEN.incrementAndGet();
        // In this order: whatever watch() does not see here yet, it does not have to close.
        if (!brake.leased()) throw new IOException("the lease has ended");
        s.connect(new InetSocketAddress(address, port), (int) (TO_CONNECT / 1_000_000));
        s.setTcpNoDelay(true);
        socket = (SSLSocket) tls.createSocket(s, address.getHostAddress(), port, true);
        socket.startHandshake();
        read = new Counted(socket.getInputStream());
        in = new ObjectInputStream(read);
        out = new ObjectOutputStream(socket.getOutputStream());
        out.flush();
        lastUsed = System.nanoTime();
        within(2 * IDLE);
        hasAnswered = false;
    }

    @Override
    public void close() {
        Socket s = plain;
        if (s == null) return;
        if (out != null && !hasAnswered && brake.leased()) wasted();
        if (socket != null) {
            within(TO_WRITE); // says goodbye, if there is still anybody
            hangUp(socket);
        }
        hangUp(s);
        plain = null;
        socket = null;
        in = null;
        out = null;
        OPEN.decrementAndGet();
    }

    private static final class Counted extends FilterInputStream {
        long total;
        long sinceQuestion;

        Counted(InputStream in) {
            super(in);
        }

        @Override
        public int read() throws IOException {
            int b = super.read();
            if (b >= 0) count(1);
            return b;
        }

        @Override
        public int read(byte[] to, int from, int length) throws IOException {
            int n = super.read(to, from, length);
            if (n > 0) count(n);
            return n;
        }

        private void count(int n) throws IOException {
            total += n;
            sinceQuestion += n;
            if (sinceQuestion > LARGEST_ANSWER) throw new IOException("an answer of more than " + (LARGEST_ANSWER >> 20) + " MB");
        }
    }
}
