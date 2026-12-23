import alien.taskQueue.Job;

import java.io.Closeable;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.function.BooleanSupplier;

/** One connection to the landing database, used by one thread and opened again whenever it breaks. */
final class Landing implements Closeable {
    /** Any number; it only has to be the same in every fetcher. */
    private static final long ONLY_ONE_FETCHER = 7_216_035_144L;

    /** Not written, because the writing was no longer allowed. */
    static final class Dropped extends Exception {
        private static final long serialVersionUID = 1;
    }

    interface Row {
        void read(long job, int seconds);
    }

    private final String url;
    private final Properties login;
    private final int patience;
    private Connection db;
    private boolean only;
    private BooleanSupplier allowed = () -> false;

    /** @param patience seconds after which a silent database counts as away */
    Landing(String url, Properties login, double patience) {
        this.url = url;
        this.patience = (int) (Time.steady(patience) / 1_000_000);
        this.login = new Properties();
        this.login.putAll(login);
        this.login.setProperty("ApplicationName", "job-details-fetcher");
        this.login.setProperty("connectTimeout", "5");
        this.login.setProperty("socketTimeout", "10"); // for the login; then `patience`
        this.login.setProperty("tcpKeepAlive", "true");
        // after a failover the old primary may still answer, as a replica
        this.login.setProperty("targetServerType", "primary");
        // If this program's node vanishes, the server notices within a minute and gives the lock to its replacement. That is
        // tcp_user_timeout: where it is set, as in our database (3 minutes), Linux does not count the keepalives.
        // statement_timeout is for one portion of a look, not for all of it.
        this.login.setProperty("options", "-c tcp_keepalives_idle=30 -c tcp_keepalives_interval=10 -c tcp_keepalives_count=3 -c tcp_user_timeout=60000 "
                + "-c statement_timeout=60s");
    }

    private Connection open() throws SQLException {
        if (db == null) {
            db = DriverManager.getConnection(url, login);
            db.setNetworkTimeout(Runnable::run, patience);
        }
        return db;
    }

    /**
     * Whether this connection holds the lock. The database gives it up when the connection ends, which this side may
     * notice much later, and after a failover the new primary knows nothing of it. So a yes is worth something only for
     * a while: Fetcher.hold.
     */
    boolean only() throws SQLException {
        open();
        try (Statement s = db.createStatement(); ResultSet r = s.executeQuery(only ? "SELECT true" : "SELECT pg_try_advisory_lock(" + ONLY_ONE_FETCHER + ")")) {
            r.next();
            only = r.getBoolean(1);
            return only;
        }
    }

    /** Reads (job, seconds) rows, a portion at a time: after a long break there can be a million. */
    void read(String query, Row row) throws SQLException {
        open().setAutoCommit(false); // otherwise the driver fetches everything at once
        try (Statement s = db.createStatement()) {
            s.setFetchSize(10_000);
            try (ResultSet r = s.executeQuery(query)) {
                while (r.next()) row.read(r.getLong(1), r.getInt(2));
            }
            db.commit();
        }
        db.setAutoCommit(true);
    }

    /** @param allowed asked before every statement and every repetition; when it says no, that one is Dropped */
    void writeWhile(BooleanSupplier allowed) {
        this.allowed = allowed;
    }

    /** Runs one statement; tries again when the database, not the statement, is the problem, for as long as it is allowed. */
    private void write(String statement, Object[]... columns) throws SQLException, InterruptedException, Dropped {
        for (double wait = 1;; wait = Math.min(10, wait * 2)) {
            if (!allowed.getAsBoolean()) throw new Dropped();
            Pulse.beat();
            try (PreparedStatement s = open().prepareStatement(statement)) {
                for (int i = 0; i < columns.length; i++) s.setArray(i + 1, db.createArrayOf(columns[i] instanceof Long[] ? "bigint" : "text", columns[i]));
                s.executeUpdate();
                return;
            } catch (SQLException e) {
                close();
                if (refusesTheRow(e)) throw e;
                Log.line("the database takes no rows, trying again: %s", e.getMessage());
            }
            Pulse.sleep(Time.nanos(wait));
        }
    }

    void writeStatuses(Collection<Job> jobs) throws SQLException, InterruptedException, Dropped {
        write(Rows.STATUSES, jobs.stream().map(j -> j.queueId).toArray(Long[]::new), jobs.stream().map(Job::getStatusName).toArray(String[]::new),
                jobs.stream().map(j -> j.received > 0 ? j.received : null).toArray(Long[]::new));
    }

    /**
     * Writes rows with their flags, in one statement: all of them or none. The collector writes one after the other, and
     * loses a row, or writes it twice, when it stops in between. If the database refuses one for what is in it, the others are
     * written in halves, and that one gets its flag only, as with the collector.
     */
    void writeDetails(Kind kind, Map<Long, Object[]> rows) throws SQLException, InterruptedException, Dropped {
        try {
            Long[] jobs = rows.keySet().toArray(new Long[0]);
            Object[][] full = rows.values().stream().filter(Objects::nonNull).toArray(Object[][]::new);
            if (full.length == 0) {
                write(kind == Kind.JDL ? Rows.JDL_FLAGS : Rows.TRACE_FLAGS, new Object[][] {jobs});
                return;
            }
            Object[][] columns = new Object[full[0].length + 1][];
            columns[0] = jobs;
            for (int c = 1; c < columns.length; c++) {
                int column = c - 1;
                columns[c] = Arrays.stream(full).map(row -> row[column]).toArray(full[0][column] instanceof Long ? Long[]::new : String[]::new);
            }
            write(kind == Kind.JDL ? Rows.JDLS : Rows.TRACES, columns);
        } catch (SQLException e) {
            List<Long> jobs = new ArrayList<>(rows.keySet());
            if (jobs.size() == 1) {
                if (rows.get(jobs.get(0)) == null) throw e;
                Log.line("%s of %d: noted as done without a row, as the collector does with one it cannot write", kind.label, jobs.get(0));
                writeDetails(kind, Collections.singletonMap(jobs.get(0), null));
                return;
            }
            Map<Long, Object[]> half = new LinkedHashMap<>(rows);
            half.keySet().retainAll(jobs.subList(0, jobs.size() / 2));
            writeDetails(kind, half);
            half = new LinkedHashMap<>(rows);
            half.keySet().retainAll(jobs.subList(jobs.size() / 2, jobs.size()));
            writeDetails(kind, half);
        }
    }

    /** Bad or too much data, or a constraint. */
    static boolean refusesTheRow(SQLException e) {
        String state = String.valueOf(e.getSQLState());
        return state.startsWith("22") || state.startsWith("23") || state.startsWith("54");
    }

    @Override
    public void close() {
        try {
            if (db != null) db.close();
        } catch (SQLException e) {
            // it is gone either way
        }
        db = null;
        only = false;
    }
}
