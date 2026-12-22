package datafinder;

import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.eclipse.collections.api.factory.Maps;
import org.finos.legend.engine.language.pure.compiler.Compiler;
import org.finos.legend.engine.language.pure.compiler.toPureGraph.CompileContext;
import org.finos.legend.engine.language.pure.compiler.toPureGraph.HelperValueSpecificationBuilder;
import org.finos.legend.engine.language.pure.compiler.toPureGraph.PureModel;
import org.finos.legend.engine.language.pure.grammar.from.PureGrammarParser;
import org.finos.legend.engine.plan.execution.PlanExecutor;
import org.finos.legend.engine.plan.execution.result.Result;
import org.finos.legend.engine.plan.execution.result.StreamingResult;
import org.finos.legend.engine.plan.execution.result.serialization.SerializationFormat;
import org.finos.legend.engine.plan.execution.stores.relational.plugin.Relational;
import org.finos.legend.engine.plan.generation.PlanGenerator;
import org.finos.legend.engine.plan.generation.transformers.LegendPlanTransformers;
import org.finos.legend.engine.plan.platform.PlanPlatform;
import org.finos.legend.engine.protocol.pure.m3.function.Function;
import org.finos.legend.engine.protocol.pure.v1.model.context.PureModelContextData;
import org.finos.legend.engine.protocol.pure.v1.model.executionPlan.SingleExecutionPlan;
import org.finos.legend.engine.shared.core.identity.Identity;
import org.finos.legend.engine.shared.core.vault.PropertiesVaultImplementation;
import org.finos.legend.engine.shared.core.vault.Vault;
import org.finos.legend.pure.generated.Root_meta_pure_executionPlan_ExecutionOptionContext_Impl;
import org.finos.legend.pure.generated.Root_meta_pure_executionPlan_featureFlag_FeatureFlagOption_Impl;
import org.finos.legend.pure.generated.Root_meta_pure_runtime_ExecutionContext;
import org.postgresql.PGConnection;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.StringReader;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

import static org.finos.legend.pure.generated.core_relational_java_platform_binding_legendJavaPlatformBinding_relationalLegendJavaPlatformBindingExtension.Root_meta_relational_executionPlan_platformBinding_legendJava_relationalExtensionsWithLegendJavaPlatformBinding__Extension_MANY_;

/**
 * Runs a Legend query on PostgreSQL in a container, the way Legend's own relational tests run: the suite's tables are made from the schema the
 * Python side writes (the PostgreSQL spelling of the suite's schema.sql), loaded from its CSVs, and a Pure function is compiled with the model, the
 * mapping and a runtime on that database, planned for Java, and executed.
 */
public final class LegendHarness
{
    private static final DockerImageName IMAGE = DockerImageName.parse("pgvector/pgvector:pg16").asCompatibleSubstituteFor("postgres");
    /** The database the queries run on: ``duckdb`` (the default: in the process, no container) or ``postgres`` (a container), by ``-Dlegend.db=``. */
    public static final String BACKEND = System.getProperty("legend.db", "duckdb");
    private static PostgreSQLContainer<?> container;
    private static java.nio.file.Path duckdbFile;
    private static String loadedSuite;
    private static PlanExecutor executor;
    private static final java.util.Map<String, PureModel> MODELS = new java.util.HashMap<>();

    private LegendHarness()
    {
    }

    private static synchronized void database() throws IOException
    {
        if (executor != null)
        {
            return;
        }
        Properties properties = new Properties();
        if (BACKEND.equals("postgres"))
        {
            container = new PostgreSQLContainer<>(IMAGE).withDatabaseName("specs").withUsername("test").withPassword("test").withStartupAttempts(3);
            container.start();
            properties.put("postgresql.user", "test");
            properties.put("postgresql.password", "test");
            Runtime.getRuntime().addShutdownHook(new Thread(() -> container.stop()));
        }
        else if (BACKEND.equals("duckdb"))
        {
            duckdbFile = java.nio.file.Files.createTempDirectory("legend-duckdb").resolve("specs.duckdb");
        }
        else
        {
            throw new IllegalStateException("legend.db must be duckdb or postgres, not " + BACKEND);
        }
        Vault.INSTANCE.registerImplementation(new PropertiesVaultImplementation(properties));
        executor = PlanExecutor.newPlanExecutor(Relational.build());
    }

    /** The connection of the runtime of the Pure model, on the database that the queries run on. */
    private static String connection()
    {
        if (BACKEND.equals("postgres"))
        {
            return "type: Postgres;\n          specification: Static { name: 'specs'; host: '" + container.getHost() + "'; port: "
                    + container.getMappedPort(PostgreSQLContainer.POSTGRESQL_PORT) + "; };\n"
                    + "          auth: UserNamePassword { baseVaultReference: 'postgresql.'; userNameVaultReference: 'user'; passwordVaultReference: 'password'; };";
        }
        return "type: DuckDB;\n          specification: DuckDB { path: '" + duckdbFile + "'; };\n          auth: Test;";
    }

    private static String resource(String path)
    {
        try (InputStream in = LegendHarness.class.getResourceAsStream("/" + path))
        {
            if (in == null)
            {
                throw new IllegalStateException("No resource " + path);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        catch (IOException e)
        {
            throw new IllegalStateException(e);
        }
    }

    /** Make the tables of the suite afresh and load them: ``<suite>/schema.<db>.sql`` (statements apart by a blank line) and ``<suite>/data/<schema>.<table>.csv``. */
    public static synchronized void loadSuite(String suite) throws Exception
    {
        database();
        if (suite.equals(loadedSuite))
        {
            return;
        }
        if (BACKEND.equals("duckdb"))
        {
            // a file for each suite: Legend's connection to the last one keeps it open
            duckdbFile = java.nio.file.Files.createTempDirectory("legend-duckdb").resolve("specs.duckdb");
        }
        String url = BACKEND.equals("postgres") ? container.getJdbcUrl() : "jdbc:duckdb:" + duckdbFile;
        try (Connection connection = BACKEND.equals("postgres") ? DriverManager.getConnection(url, container.getUsername(), container.getPassword()) : DriverManager.getConnection(url))
        {
            for (String statement : resource(suite + "/schema." + BACKEND + ".sql").split("\\n\\s*\\n"))
            {
                if (!statement.isBlank())
                {
                    try (Statement s = connection.createStatement())
                    {
                        s.execute(statement.trim());
                    }
                }
            }
            for (String table : resource(suite + "/tables.txt").split("\\R"))
            {
                if (table.isBlank())
                {
                    continue;
                }
                String quoted = "\"" + String.join("\".\"", table.split("\\.")) + "\"";
                if (BACKEND.equals("postgres"))
                {
                    String csv = resource(suite + "/data/" + table + ".csv");
                    connection.unwrap(PGConnection.class).getCopyAPI().copyIn("COPY " + quoted + " FROM STDIN WITH (FORMAT csv, HEADER true)", new StringReader(csv));
                }
                else
                {
                    java.nio.file.Path csv = duckdbFile.resolveSibling(suite + "." + table + ".csv");
                    java.nio.file.Files.writeString(csv, resource(suite + "/data/" + table + ".csv"));
                    try (Statement s = connection.createStatement())
                    {
                        s.execute("COPY " + quoted + " FROM '" + csv + "' (FORMAT csv, HEADER true)");
                    }
                }
            }
        }
        loadedSuite = suite;
    }

    /** The model, parsed and compiled once for all the queries that run on it. */
    private static synchronized PureModel model(String modelResource)
    {
        return MODELS.computeIfAbsent(BACKEND + ":" + duckdbFile + ":" + modelResource, key ->
        {
            String text = resource(modelResource).replace("${CONNECTION}", connection());
            try
            {
                PureModelContextData data = PureGrammarParser.newInstance().parseModel(text);
                return Compiler.compile(data, null, Identity.getAnonymousIdentity().getName());
            }
            catch (org.finos.legend.engine.shared.core.operational.errorManagement.EngineException e)
            {
                // say where in the model Legend stopped: the text of the line is what tells what it did not accept
                if (e.getSourceInformation() != null)
                {
                    String[] lines = text.split("\\R");
                    int line = e.getSourceInformation().startLine;
                    throw new IllegalStateException(e.getMessage() + " at " + modelResource + ":" + line + " `" + (line >= 1 && line <= lines.length ? lines[line - 1].trim() : "") + "`", e);
                }
                throw e;
            }
        });
    }

    /**
     * The execution context of every query: Pure's substring indexing (zero-based, the end exclusive) is turned on, as Legend's own test runner does it for the
     * tests that return a relation (``TestExecutionContextHelper``). Without it Legend passes the start of a ``substring`` to SQL as it is, which counts from 1.
     */
    private static Root_meta_pure_runtime_ExecutionContext executionContext(PureModel model)
    {
        return new Root_meta_pure_executionPlan_ExecutionOptionContext_Impl("", null, model.getClass("meta::pure::executionPlan::ExecutionOptionContext"))
                ._executionOptionsAdd(new Root_meta_pure_executionPlan_featureFlag_FeatureFlagOption_Impl("", null, model.getClass("meta::pure::executionPlan::featureFlag::FeatureFlagOption"))
                        ._flagsAdd(model.getEnumValue("meta::pure::executionPlan::features::Feature", "CORRECT_SQL_SUBSTRING_INDEXING")));
    }

    /** The CSV that the query gives (its header, then its rows), as Legend writes it. ``functionText`` is the Pure function of the query, over the model. */
    public static String run(String modelResource, String functionText, String sqlName) throws Exception
    {
        database();
        PureModel model = model(modelResource);
        Function function = PureGrammarParser.newInstance().parseModel(functionText).getElementsOfType(Function.class).get(0);
        SingleExecutionPlan plan = PlanGenerator.generateExecutionPlan(
                HelperValueSpecificationBuilder.buildLambda(function.body, Collections.emptyList(), new CompileContext.Builder(model).build()),
                model.getMapping("spec::Mapping"), model.getRuntime("spec::Runtime"), executionContext(model), model, "vX_X_X", PlanPlatform.JAVA, null,
                Root_meta_relational_executionPlan_platformBinding_legendJava_relationalExtensionsWithLegendJavaPlatformBinding__Extension_MANY_(model.getExecutionSupport()),
                LegendPlanTransformers.transformers);
        if (sqlName != null)
        {
            recordSql(sqlName, plan);
        }
        Result result = executor.execute(plan, Maps.mutable.empty(), null, Identity.getAnonymousIdentity());
        StreamingResult streaming = (StreamingResult) result;
        return streaming.flush(streaming.getSerializer(SerializationFormat.CSV));
    }

    /**
     * The spec expects the query to be refused (``kind`` says what went wrong: type, value or unsupported, and ``message`` is the finder's). Legend must refuse it
     * too, as it compiles, plans or runs the query: the words of its refusal are its own and are not compared. A query that Legend runs and gives rows for is a
     * difference.
     */
    public static void assertError(String modelResource, String functionText, String kind, String message) throws Exception
    {
        String rows;
        try
        {
            rows = run(modelResource, functionText, null);
        }
        catch (Throwable thrown)
        {
            return;
        }
        throw new AssertionError("Error: the spec expects the " + kind + " error \"" + message + "\" but Legend runs the query and gives " + (rows.split("\\R").length - 1) + " rows");
    }

    /**
     * The SQL that Legend's planner wrote for the query, whole (every statement of the plan, one to a line) is the file ``legend_sql/<sqlName>.sql``, as the
     * SQL of an engine is a file of its spec. With ``DATAFINDER_UPDATE_SQL=1`` the file is written from the plan instead, to be read and committed: it is a
     * record of the SQL Legend writes, and the rows are checked by the CSV, never by the SQL.
     */
    private static void recordSql(String sqlName, SingleExecutionPlan plan) throws IOException
    {
        String json = org.finos.legend.engine.shared.core.ObjectMapperFactory.getNewStandardObjectMapperWithPureProtocolExtensionSupports().writeValueAsString(plan);
        List<String> statements = new ArrayList<>();
        collectSql(new com.fasterxml.jackson.databind.ObjectMapper().readTree(json), statements);
        String actual = String.join("\n", statements) + "\n";
        java.nio.file.Path file = java.nio.file.Paths.get("legend_sql", BACKEND, sqlName + ".sql");
        if (System.getenv("DATAFINDER_UPDATE_SQL") != null)
        {
            java.nio.file.Files.createDirectories(file.getParent());
            java.nio.file.Files.writeString(file, actual);
            return;
        }
        if (!java.nio.file.Files.isRegularFile(file))
        {
            throw new AssertionError(file + " is missing: run with DATAFINDER_UPDATE_SQL=1 to write it");
        }
        String expected = java.nio.file.Files.readString(file);
        if (!expected.equals(actual))
        {
            throw new AssertionError("The SQL Legend writes differs from " + file + ".\nExpected: " + expected + "Actual:   " + actual);
        }
    }

    private static void collectSql(com.fasterxml.jackson.databind.JsonNode node, List<String> found)
    {
        if (node.isObject())
        {
            if (node.has("_type") && "sql".equals(node.get("_type").asText()) && node.has("sqlQuery"))
            {
                found.add(node.get("sqlQuery").asText().replace("\n", " "));
            }
            node.fields().forEachRemaining(e -> collectSql(e.getValue(), found));
        }
        else if (node.isArray())
        {
            node.forEach(n -> collectSql(n, found));
        }
    }

    /** Assert that the CSV Legend gave is the expected rows of the spec (its file: names, types, rows), in order when the spec orders them. */
    public static void assertRows(String expectedResource, String actualCsv, boolean ordered) throws IOException
    {
        assertRows(expectedResource, actualCsv, ordered, false);
    }

    /** ``approximate`` is the spec's own: its numbers are the same when they are within 1e-9 of each other (relative or absolute), as the finder's tests compare them. */
    public static void assertRows(String expectedResource, String actualCsv, boolean ordered, boolean approximate) throws IOException
    {
        List<List<String>> expected = rows(resource(expectedResource), 2);
        List<List<String>> actual = rows(actualCsv, 1);
        StringBuilder differences = new StringBuilder();
        String expectedHeader = String.join(",", expected.get(0));
        String actualHeader = String.join(",", actual.get(0));
        if (!expectedHeader.equals(actualHeader))
        {
            differences.append("Columns: expected ").append(expectedHeader).append(" but Legend gave ").append(actualHeader).append('\n');
        }
        List<List<String>> want = new ArrayList<>(expected.subList(1, expected.size()));
        List<List<String>> got = new ArrayList<>(actual.subList(1, actual.size()));
        if (!ordered)
        {
            want.sort((a, b) -> sortKey(a).compareTo(sortKey(b)));
            got.sort((a, b) -> sortKey(a).compareTo(sortKey(b)));
        }
        // the rows are compared whatever the names of the columns are, by position
        if (expected.get(0).size() != actual.get(0).size())
        {
            differences.append("Rows: not compared, the number of columns differs\n");
        }
        else if (!sameRows(want, got, approximate))
        {
            differences.append("Rows: expected ").append(want).append(" but Legend gave ").append(got).append('\n');
        }
        if (differences.length() > 0)
        {
            throw new AssertionError(differences.toString().trim());
        }
    }

    private static boolean sameRows(List<List<String>> want, List<List<String>> got, boolean approximate)
    {
        if (want.size() != got.size())
        {
            return false;
        }
        for (int i = 0; i < want.size(); i++)
        {
            for (int j = 0; j < want.get(i).size(); j++)
            {
                if (!same(want.get(i).get(j), got.get(i).get(j), approximate))
                {
                    return false;
                }
            }
        }
        return true;
    }

    private static boolean same(String expected, String actual, boolean approximate)
    {
        if (expected.equals(actual))
        {
            return true;
        }
        try
        {
            if (new BigDecimal(expected).compareTo(new BigDecimal(actual)) == 0)
            {
                return true;
            }
            return approximate && isClose(Double.parseDouble(expected), Double.parseDouble(actual));
        }
        catch (NumberFormatException e)
        {
            LocalDateTime expectedMoment = moment(expected);
            if (expectedMoment != null)
            {
                return expectedMoment.equals(moment(actual));
            }
            return expected.equalsIgnoreCase(actual) && (expected.equalsIgnoreCase("true") || expected.equalsIgnoreCase("false"));
        }
    }

    private static boolean isClose(double expected, double actual)
    {
        double difference = Math.abs(expected - actual);
        return difference <= Math.max(1e-9 * Math.max(Math.abs(expected), Math.abs(actual)), 1e-9);
    }

    private static final java.util.regex.Pattern MOMENT = java.util.regex.Pattern.compile("(\\d{4}-\\d\\d-\\d\\d)[T ](\\d\\d:\\d\\d:\\d\\d)(\\.\\d+)?");

    /** A date and time as a value, whichever way it is written (a T or a space, and the fraction of a second as long as it is): null for any other text. A date alone is not one. */
    private static LocalDateTime moment(String text)
    {
        java.util.regex.Matcher matcher = MOMENT.matcher(text);
        if (!matcher.matches())
        {
            return null;
        }
        LocalDateTime moment = LocalDateTime.parse(matcher.group(1) + "T" + matcher.group(2));
        if (matcher.group(3) != null)
        {
            String fraction = (matcher.group(3).substring(1) + "000000000").substring(0, 9);
            moment = moment.withNano(Integer.parseInt(fraction));
        }
        return moment;
    }

    /** What a row is sorted by when the order does not matter: its datetimes in one spelling, so that the same rows come in the same order. */
    private static String sortKey(List<String> row)
    {
        StringBuilder key = new StringBuilder();
        for (String cell : row)
        {
            LocalDateTime moment = moment(cell);
            key.append(moment == null ? cell : moment.toString()).append('\u0001');
        }
        return key.toString();
    }

    /** The rows of a CSV, whose first ``header`` lines are the header (the names, and for a spec the types). The names come first in the result. */
    private static List<List<String>> rows(String csv, int header) throws IOException
    {
        List<List<String>> rows = new ArrayList<>();
        try (CSVParser parser = CSVFormat.DEFAULT.parse(new StringReader(csv)))
        {
            int line = 0;
            for (CSVRecord record : parser)
            {
                line++;
                if (line > 1 && line <= header)
                {
                    continue;  // the types of an expected file
                }
                List<String> cells = new ArrayList<>();
                record.forEach(cells::add);
                rows.add(cells);
            }
        }
        return rows;
    }
}
