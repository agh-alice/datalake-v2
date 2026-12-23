import java.io.FileWriter;
import java.security.Permission;

/** Notes every host the program tries to reach, and lets it reach 127.0.0.1 only. */
public final class Guard extends SecurityManager {
    @Override
    public void checkPermission(Permission permission) {
    }

    @Override
    public void checkPermission(Permission permission, Object context) {
    }

    @Override
    public void checkConnect(String host, int port) {
        if (host.equals("127.0.0.1") || host.equals("localhost") || host.equals("0:0:0:0:0:0:0:1")) return;
        try (FileWriter w = new FileWriter(System.getProperty("guard.log"), true)) {
            w.write(host + " " + port + "\n");
        } catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
        throw new SecurityException("not in a test: " + host);
    }

    @Override
    public void checkConnect(String host, int port, Object context) {
        checkConnect(host, port);
    }
}
