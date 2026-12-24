import alien.api.Request;
import alien.api.ServerException;
import alien.api.taskQueue.GetJDL;
import alien.api.taskQueue.GetJob;
import alien.api.taskQueue.GetPS;
import alien.api.taskQueue.GetTraceLog;
import alien.taskQueue.Job;
import alien.taskQueue.JobStatus;

import java.io.BufferedReader;
import java.io.FileInputStream;
import java.io.FileWriter;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.OutputStream;
import java.io.PrintWriter;
import java.io.Serializable;
import java.lang.reflect.Field;
import java.net.InetAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.TrustManagerFactory;

/**
 * Stands in for CERN's server, on 127.0.0.1: TLS with client certificates, then the library's own request objects over
 * Java object streams, strictly one after the other per connection, as DispatchSSLServer does it.
 *
 * Arguments: key store, its password, the jobs (see world.py), a log of everything that arrives. Commands on standard
 * input: "delay MS", "errors SHARE", "breaks SHARE", "refuse yes|no", "hang yes|no", "drip yes|no" (a byte now and then),
 * "nobody yes|no" (questions about the status are answered with an empty list), "nolist yes|no" (with none at all),
 * "undated yes|no" (submit times of 0 and -1), "huge JOB" (its trace has 40 MB; 0: all have),
 * "stranger JOB" (every list of jobs has this one, too, which nobody has asked about),
 * "everybody yes|no" (a job it does not know gets the answers of the first one in the list), "drop".
 */
final class StubJalien {
    /** A class the client does not have. */
    static final class Foreign implements Serializable {
        private static final long serialVersionUID = 1;
    }

    private static final class Known {
        long[] from;
        JobStatus[] status;
        long received;
        String jdl;
        String trace;
        String trouble;
    }

    private static final Map<Long, Known> JOBS = new HashMap<>();
    private static final Set<Socket> OPEN = ConcurrentHashMap.newKeySet();
    private static volatile long delay = 45;
    private static volatile double errors;
    private static volatile double breaks;
    private static volatile boolean refuse;
    private static volatile boolean hang;
    private static volatile boolean drip;
    private static volatile boolean nobody;
    private static volatile boolean nolist;
    private static volatile boolean undated;
    private static volatile long huge = -1;
    private static volatile boolean everybody;
    private static volatile long stranger;
    private static Known first;
    private static PrintWriter log;

    public static void main(String[] args) throws Exception {
        for (String line : Files.readAllLines(Paths.get(args[2]))) {
            String[] f = line.split("\t", -1);
            Known job = new Known();
            String[] states = f[1].split(",");
            job.from = new long[states.length];
            job.status = new JobStatus[states.length];
            for (int i = 0; i < states.length; i++) {
                job.from[i] = Long.parseLong(states[i].split("@")[1]);
                job.status[i] = JobStatus.getStatus(states[i].split("@")[0]);
            }
            job.received = Long.parseLong(f[2]);
            job.jdl = text(f[3]);
            job.trace = text(f[4]);
            job.trouble = f[5];
            JOBS.put(Long.parseLong(f[0]), job);
            if (first == null) first = job;
        }
        log = new PrintWriter(new FileWriter(args[3]), true);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        try (FileInputStream in = new FileInputStream(args[0])) {
            keys.load(in, args[1].toCharArray());
        }
        KeyManagerFactory own = KeyManagerFactory.getInstance("SunX509");
        own.init(keys, args[1].toCharArray());
        KeyStore trusted = KeyStore.getInstance("PKCS12");
        trusted.load(null, null);
        trusted.setCertificateEntry("client", keys.getCertificate(keys.aliases().nextElement()));
        TrustManagerFactory clients = TrustManagerFactory.getInstance("SunX509");
        clients.init(trusted);
        SSLContext tls = SSLContext.getInstance("TLS");
        tls.init(own.getKeyManagers(), clients.getTrustManagers(), null);
        SSLServerSocket server = (SSLServerSocket) tls.getServerSocketFactory().createServerSocket(0, 100, InetAddress.getByName("127.0.0.1"));
        server.setNeedClientAuth(true);
        thread(StubJalien::commands);
        System.out.println("PORT " + server.getLocalPort());
        while (true) {
            Socket s = server.accept();
            log("connect", s, "");
            if (refuse) {
                s.close();
                log("closed", s, "");
            } else {
                thread(() -> serve(s));
            }
        }
    }

    private static String text(String base64) {
        return base64.equals("-") ? null : new String(Base64.getDecoder().decode(base64), StandardCharsets.UTF_8);
    }

    private static void thread(Runnable r) {
        Thread t = new Thread(r);
        t.setDaemon(true);
        t.start();
    }

    private static void log(String what, Socket s, String about) {
        log.println(System.currentTimeMillis() + "\t" + what + "\t" + s.getPort() + "\t" + about);
    }

    private static void commands() {
        try (BufferedReader in = new BufferedReader(new InputStreamReader(System.in))) {
            for (String line; (line = in.readLine()) != null;) {
                String[] c = line.split(" ");
                if (c[0].equals("delay")) delay = Long.parseLong(c[1]);
                if (c[0].equals("errors")) errors = Double.parseDouble(c[1]);
                if (c[0].equals("breaks")) breaks = Double.parseDouble(c[1]);
                if (c[0].equals("refuse")) refuse = c[1].equals("yes");
                if (c[0].equals("hang")) hang = c[1].equals("yes");
                if (c[0].equals("drip")) drip = c[1].equals("yes");
                if (c[0].equals("nobody")) nobody = c[1].equals("yes");
                if (c[0].equals("nolist")) nolist = c[1].equals("yes");
                if (c[0].equals("undated")) undated = c[1].equals("yes");
                if (c[0].equals("huge")) huge = Long.parseLong(c[1]);
                if (c[0].equals("stranger")) stranger = Long.parseLong(c[1]);
                if (c[0].equals("everybody")) everybody = c[1].equals("yes");
                if (c[0].equals("drop")) for (Socket s : OPEN) s.close();
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
        System.exit(0); // the test is gone
    }

    private static void serve(Socket s) {
        try {
            OPEN.add(s);
            s.setTcpNoDelay(true);
            ObjectOutputStream out = new ObjectOutputStream(new Dripping(s.getOutputStream()));
            out.flush();
            ObjectInputStream in = new ObjectInputStream(s.getInputStream());
            while (true) {
                Object o = in.readObject();
                String about = o instanceof GetPS ? ids((GetPS) o).toString().replaceAll("[\\[\\] ]", "") : ((Request) o).getArguments().get(0);
                log(o.getClass().getSimpleName(), s, about);
                Thread.sleep(delay);
                if (hang) Thread.sleep(3_600_000);
                if (chance(breaks)) break;
                if (chance(errors)) ((Request) o).setException(new ServerException("made up", null));
                else if (!answer(o)) break;
                out.writeObject(o);
                out.flush();
            }
        } catch (Exception e) {
            // the client went away
        } finally {
            OPEN.remove(s);
            log("closed", s, "");
            try {
                s.close();
            } catch (Exception e) {
                // it is gone either way
            }
        }
    }

    private static final class Dripping extends FilterOutputStream {
        Dripping(OutputStream out) {
            super(out);
        }

        @Override
        public void write(byte[] b, int from, int length) throws IOException {
            if (!drip) {
                out.write(b, from, length);
                return;
            }
            for (int i = 0; i < length; i++) {
                out.write(b[from + i]);
                out.flush();
                try {
                    Thread.sleep(100);
                } catch (InterruptedException e) {
                    throw new IOException(e);
                }
            }
        }
    }

    private static boolean chance(double share) {
        return ThreadLocalRandom.current().nextDouble() < share;
    }

    /** @return false to hang up instead */
    private static boolean answer(Object o) throws Exception {
        if (o instanceof GetPS) {
            List<Object> jobs = new ArrayList<>();
            for (Long id : ids((GetPS) o)) {
                Known k = known(id);
                if (nobody || k == null || k.trouble.equals("unknown")) continue;
                jobs.add(k.trouble.equals("garbage") ? new Foreign() : job(id, k));
            }
            if (stranger != 0) jobs.add(job(stranger, first));
            set(o, "jobs", nolist ? null : jobs);
            return true;
        }
        long id;
        try {
            id = Long.parseLong(((Request) o).getArguments().get(0));
        } catch (RuntimeException e) {
            return true; // something else the library asks at its start
        }
        Known k = known(id);
        if (k == null) return true;
        if (k.trouble.equals("hangup")) return false;
        if (o instanceof GetJDL) set(o, "jdl", k.jdl);
        if (o instanceof GetTraceLog) set(o, "trace", huge == 0 || huge == id ? k.trace + "\n".repeat(40_000_000) : k.trace);
        if (o instanceof GetJob && !k.trouble.equals("unknown")) set(o, "job", job(id, k));
        return true;
    }

    private static Known known(long id) {
        Known k = JOBS.get(id);
        return k == null && everybody ? first : k;
    }

    private static Job job(long id, Known k) throws Exception {
        Job job = new Job();
        job.queueId = id;
        job.received = undated ? -(id % 2) : k.received;
        JobStatus status = JobStatus.WAITING;
        for (int i = 0; i < k.from.length; i++) if (System.currentTimeMillis() >= k.from[i]) status = k.status[i];
        set(job, "status", status);
        return job;
    }

    @SuppressWarnings("unchecked")
    private static List<Long> ids(GetPS q) throws Exception {
        return (List<Long>) field(q, "jobid").get(q);
    }

    private static Field field(Object o, String name) throws Exception {
        Class<?> c = o.getClass();
        while (!c.getName().startsWith("alien.")) c = c.getSuperclass(); // one of our tests asks with a class of its own
        Field f = c.getDeclaredField(name);
        f.setAccessible(true);
        return f;
    }

    private static void set(Object o, String name, Object value) throws Exception {
        field(o, name).set(o, value);
    }
}
