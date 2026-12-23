import alien.api.Request;
import alien.api.ServerException;
import alien.catalogue.access.AuthorizationFactory;
import alien.user.AliEnPrincipal;
import alien.user.JAKeyStore;

import java.io.BufferedOutputStream;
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
    /** The most CERN has been told of. More needs their answer, and then another version of this program. */
    static final int MOST_CONNECTIONS = 8;

    private static final long TO_CONNECT = Time.steady(20);
    /** Of that, for reaching the server at all: meanwhile nobody else may ask, see connect(). */
    private static final long TO_REACH = Time.steady(3);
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

    // For watch(), which decides and hangs up while holding `gate`, as a question begins while holding it: so it cannot hang
    // up on one that has just begun. Nobody waits for the network with it. `plain` is the bare connection, because
    // closing it never waits, as closing TLS can.
    private final Object gate = new Object();
    private volatile Socket plain;
    private volatile long deadline;
    private SSLSocket socket;
    private ObjectOutputStream out;
    private ObjectInputStream in;
    private Counted read;
    private long lastUsed;
    private boolean hasAnswered;
    private long lease;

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
                if (connection.endIfDue()) Log.line("hung up: a connection took too long, or nobody has used it for long");
            }
        }
    }

    /** @return whether it was for being late, not for the end of the lease */
    private boolean endIfDue() {
        synchronized (gate) {
            Socket s = plain;
            if (s == null || s.isClosed()) return false;
            boolean late = System.nanoTime() - deadline > 0;
            if (late || !brake.leased()) hangUp(s);
            return late;
        }
    }

    /** Lets go of what belonged to a connection that watch() has closed: up to ENOUGH_READ of memory. */
    void tidy() {
        Socket s = plain;
        if (s != null && s.isClosed()) close();
    }

    static long open() {
        return ALL.stream().map(connection -> connection.plain).filter(s -> s != null && !s.isClosed()).count();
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

    /** The connection was closed here, or the lease has ended, while it was waiting for its turn. */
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
                if (plain != null && (read.total > ENOUGH_READ || System.nanoTime() - lastUsed > IDLE)) close();
                if (plain == null) connect();
                T request = question.apply(user);
                answer = ask(kind, request);
                @SuppressWarnings("unchecked")
                T same = (T) answer;
                if (same.getException() != null) throw same.getException();
                return same;
            } catch (Closed e) {
                // with a new connection, then
            } catch (IOException e) {
                if (!hasAnswered && !(e instanceof NoConnection) && brake.leased()) wasted();
                throw e;
            } finally {
                if (answer == null) close();
            }
        }
    }

    /** The lease during which the last question left. */
    long lease() {
        return lease;
    }

    private Object ask(Kind kind, Request request) throws IOException, InterruptedException {
        long[] sent = new long[1];
        brake.send(() -> {
            synchronized (gate) {
                if (plain.isClosed()) throw new Closed();
                within(TO_WRITE);
            }
            out.writeUnshared(request); // into the buffer
            // The last thing before the bytes go out: this program may have stood still at any point up to here.
            lease = brake.whichLease();
            if (lease == 0) throw new Closed();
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
                brake.send(() -> user = AuthorizationFactory.getDefaultUser());
                if (user == null) throw new IOException("CERN's LDAP did not say whose certificate this is");
            }
            InetAddress[] addresses = InetAddress.getAllByName(host);
            InetAddress address = addresses[ThreadLocalRandom.current().nextInt(addresses.length)];
            // A turn lasts until the server is reached: if that takes long, nobody else may have asked meanwhile, or the
            // connection would come on top of the requests of a later second.
            brake.send(() -> reach(address));
            speak(address);
            metrics.asked(Kind.CONNECT, "ok");
        } catch (Closed e) {
            throw e;
        } catch (IOException | RuntimeException e) {
            close();
            if (brake.leased()) wasted();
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

    private void reach(InetAddress address) throws IOException {
        Socket s = new Socket();
        synchronized (gate) {
            plain = s;
            within(TO_CONNECT);
        }
        if (!brake.leased()) throw new Closed();
        s.connect(new InetSocketAddress(address, port), (int) (TO_REACH / 1_000_000));
    }

    private void speak(InetAddress address) throws IOException {
        Socket s = plain;
        s.setTcpNoDelay(true);
        socket = (SSLSocket) tls.createSocket(s, address.getHostAddress(), port, true);
        socket.startHandshake();
        read = new Counted(socket.getInputStream());
        in = new ObjectInputStream(read);
        out = new ObjectOutputStream(new BufferedOutputStream(socket.getOutputStream(), 1 << 16)); // nothing goes out before flush()
        out.flush();
        lastUsed = System.nanoTime();
        within(2 * IDLE);
        hasAnswered = false;
    }

    @Override
    public void close() {
        Socket s = plain;
        if (s == null) return;
        if (socket != null) {
            within(TO_WRITE); // says goodbye, if there is still anybody
            hangUp(socket);
        }
        hangUp(s);
        plain = null;
        socket = null;
        in = null;
        out = null;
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
