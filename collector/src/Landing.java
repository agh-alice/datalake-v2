import java.io.Closeable;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/** One connection to the landing database, used by one thread and opened again whenever it breaks. */
final class Landing implements Closeable {
    /** Any number; it only has to be the same in every fetcher. */
    private static final long ONLY_ONE_FETCHER = 7_216_035_144L;

    interface Row {
        void read(long job, int seconds);
    }

    private final String url;
    private final Properties login;
    private Connection db;
    private boolean only;

    Landing(String url, Properties login) {
        this.url = url;
        this.login = new Properties();
        this.login.putAll(login);
        this.login.setProperty("ApplicationName", "job-details-fetcher");
        this.login.setProperty("connectTimeout", "5");
        this.login.setProperty("socketTimeout", "90");
        this.login.setProperty("tcpKeepAlive", "true");
        // after a failover the old primary may still answer, as a replica
        this.login.setProperty("targetServerType", "primary");
        // If this program's node vanishes, the server notices within a minute, and its replacement gets the lock.
        this.login.setProperty("options", "-c tcp_keepalives_idle=30 -c tcp_keepalives_interval=10 -c tcp_keepalives_count=3 -c statement_timeout=60s");
    }

    private Connection open() throws SQLException {
        if (db == null) {
            db = DriverManager.getConnection(url, login);
        }
        return db;
    }

    /**
     * Whether this is the only fetcher at work. The database keeps the lock for as long as the connection
     * lives, so two of them can never use the limit twice, whatever Kubernetes does. Fails if the
     * connection, and so the lock, is gone.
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

    /** Runs one statement; tries again for as long as it takes when the database, not the statement, is the problem. */
    void write(String statement) throws SQLException, InterruptedException {
        for (double wait = 1;; wait = Math.min(10, wait * 2)) {
            try (Statement s = open().createStatement()) {
                s.executeUpdate(statement);
                return;
            } catch (SQLException e) {
                close();
                if (refusesTheRow(e)) throw e;
                Log.line("the database takes no rows, trying again: %s", e.getMessage());
            }
            Thread.sleep(Time.millis(wait));
        }
    }

    /**
     * Writes rows with their flags, see Rows.details. If the database refuses one for what is in it, the others are
     * written in halves, and that one gets its flag only, as with the collector.
     */
    void writeDetails(Kind kind, Map<Long, String> rows) throws SQLException, InterruptedException {
        try {
            write(Rows.details(kind, rows));
        } catch (SQLException e) {
            List<Long> jobs = new ArrayList<>(rows.keySet());
            if (jobs.size() == 1) {
                if (rows.get(jobs.get(0)) == null) throw e;
                Log.line("%s of %d: noted as done without a row, as the collector does with one it cannot write", kind.label, jobs.get(0));
                writeDetails(kind, Collections.singletonMap(jobs.get(0), null));
                return;
            }
            Map<Long, String> half = new LinkedHashMap<>(rows);
            half.keySet().retainAll(jobs.subList(0, jobs.size() / 2));
            writeDetails(kind, half);
            half = new LinkedHashMap<>(rows);
            half.keySet().retainAll(jobs.subList(jobs.size() / 2, jobs.size()));
            writeDetails(kind, half);
        }
    }

    /** Bad or too much data, a constraint, or a number like Infinity, which the collector writes without quotes. */
    static boolean refusesTheRow(SQLException e) {
        String state = String.valueOf(e.getSQLState());
        return state.startsWith("22") || state.startsWith("23") || state.startsWith("54") || state.equals("42703");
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
