import java.io.Closeable;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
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

    Connection open() throws SQLException {
        if (db == null) {
            db = DriverManager.getConnection(url, login);
            db.setAutoCommit(false);
        }
        return db;
    }

    /**
     * Whether this is the only fetcher at work. The database keeps the lock for as long as the connection
     * lives, so two of them can never use the limit twice, whatever Kubernetes does.
     */
    boolean only() throws SQLException {
        open();
        if (only) return true;
        try (Statement s = db.createStatement(); ResultSet r = s.executeQuery("SELECT pg_try_advisory_lock(" + ONLY_ONE_FETCHER + ")")) {
            r.next();
            only = r.getBoolean(1);
            db.commit();
            return only;
        }
    }

    /** Reads (job, seconds) rows, a portion at a time: after a long break there can be a million. */
    void read(String query, Row row) throws SQLException {
        try (Statement s = open().createStatement()) {
            s.setFetchSize(10_000);
            try (ResultSet r = s.executeQuery(query)) {
                while (r.next()) row.read(r.getLong(1), r.getInt(2));
            }
            db.commit();
        }
    }

    /** Runs one statement; tries again for as long as it takes when the database, not the statement, is the problem. */
    void write(String statement) throws SQLException, InterruptedException {
        run(null, statement);
    }

    /**
     * Writes a job's row and its flag together, or neither: the collector writes one after the other, and
     * loses the row, or writes it twice, when it stops in between. If the flag is set already, or the job
     * is gone, nothing is written.
     *
     * @param insert null to set the flag only
     * @return false if the database refused the row for what is in it. The collector then sets the flag
     *         all the same, and so does this.
     */
    boolean writeDetails(String flag, long job, String insert) throws SQLException, InterruptedException {
        String set = "UPDATE job_info SET " + flag + " = true WHERE job_id = " + job + " AND " + flag + " IS FALSE";
        try {
            run(set, insert);
            return insert != null;
        } catch (SQLException e) {
            if (insert == null) throw e;
            run(set, null);
            return false;
        }
    }

    private void run(String first, String then) throws SQLException, InterruptedException {
        for (double wait = 1;; wait = Math.min(10, wait * 2)) {
            try (Statement s = open().createStatement()) {
                if ((first == null || s.executeUpdate(first) > 0) && then != null) s.executeUpdate(then);
                db.commit();
                return;
            } catch (SQLException e) {
                close();
                if (refusesTheRow(e)) throw e;
                Log.line("the database does not take a row, trying again: %s", e.getMessage());
            }
            Thread.sleep(Time.millis(wait));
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
