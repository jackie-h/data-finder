import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

/**
 * Runs Legend's SQL on H2, as Legend does, for the dev-time tool that writes the expected results of the ported tests (tools/h2.py).
 *
 * Usage: java -cp h2.jar:. H2Run <queries file> <data script>...
 *
 * The data scripts run first, in order, on an in-memory database. The queries file holds the queries, each ended by a line of "-----". For each query
 * one line of JSON is written: {"ok":true,"columns":[{"name":..,"type":..}],"rows":[[..]]}, where a cell is its text or null, or {"ok":false,"error":..}.
 */
public class H2Run {
    // the settings Legend opens its H2 test databases with (legend-engine-xt-relationalStore-h2-execution-2.1.214, H2Defaults)
    static final String LEGEND_H2_PROPERTIES = ";NON_KEYWORDS=ANY,ASYMMETRIC,AUTHORIZATION,CAST,CURRENT_PATH,CURRENT_ROLE,DAY,DEFAULT,ELSE,END,HOUR,KEY,MINUTE,MONTH,SECOND,SESSION_USER,SET,SOME,SYMMETRIC,SYSTEM_USER,TO,UESCAPE,USER,VALUE,WHEN,YEAR,OVER;MODE=LEGACY;DEFAULT_NULL_ORDERING=HIGH";

    static String json(String s) {
        if (s == null) return "null";
        StringBuilder b = new StringBuilder("\"");
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"': b.append("\\\""); break;
                case '\\': b.append("\\\\"); break;
                case '\n': b.append("\\n"); break;
                case '\r': b.append("\\r"); break;
                case '\t': b.append("\\t"); break;
                default:
                    if (c < 0x20) b.append(String.format("\\u%04x", (int) c)); else b.append(c);
            }
        }
        return b.append('"').toString();
    }

    static String run(Statement st, String sql) {
        try {
            boolean hasResult = st.execute(sql);
            if (!hasResult) return "{\"ok\":true,\"columns\":[],\"rows\":[]}";
            try (ResultSet rs = st.getResultSet()) {
                ResultSetMetaData md = rs.getMetaData();
                int n = md.getColumnCount();
                StringBuilder out = new StringBuilder("{\"ok\":true,\"columns\":[");
                for (int i = 1; i <= n; i++) {
                    if (i > 1) out.append(',');
                    out.append("{\"name\":").append(json(md.getColumnLabel(i))).append(",\"type\":").append(json(md.getColumnTypeName(i)))
                       .append(",\"nullable\":").append(md.isNullable(i) != ResultSetMetaData.columnNoNulls).append('}');
                }
                out.append("],\"rows\":[");
                boolean first = true;
                while (rs.next()) {
                    if (!first) out.append(',');
                    first = false;
                    out.append('[');
                    for (int i = 1; i <= n; i++) {
                        if (i > 1) out.append(',');
                        out.append(json(rs.getString(i)));
                    }
                    out.append(']');
                }
                return out.append("]}").toString();
            }
        } catch (Exception e) {
            return "{\"ok\":false,\"error\":" + json(String.valueOf(e.getMessage())) + "}";
        }
    }

    public static void main(String[] args) throws Exception {
        String queries = new String(Files.readAllBytes(Paths.get(args[0])), StandardCharsets.UTF_8);
        try (Connection c = DriverManager.getConnection("jdbc:h2:mem:legend;DB_CLOSE_DELAY=-1" + LEGEND_H2_PROPERTIES)) {
            try (Statement st = c.createStatement()) {
                for (int i = 1; i < args.length; i++) {
                    for (String line : Files.readAllLines(Paths.get(args[i]), StandardCharsets.UTF_8)) {
                        String t = line.trim();
                        if (t.isEmpty() || t.startsWith("--")) continue;
                        st.execute(t.endsWith(";") ? t.substring(0, t.length() - 1) : t);
                    }
                }
                for (String q : queries.split("\n-----\n")) {
                    if (q.trim().isEmpty()) continue;
                    System.out.println(run(st, q.trim()));
                }
            }
        }
    }
}
