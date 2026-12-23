/** What can be asked of CERN. CONNECT stands for opening a connection: it costs a request, too. */
enum Kind {
    CONNECT, STATUS, TRACE, JDL;

    final String label = name().toLowerCase(java.util.Locale.ROOT);
}
