import java.nio.file.*;
import java.nio.charset.StandardCharsets;
import org.neo4j.cypher.internal.parser.Cypher25AstParserFactory;
import org.neo4j.cypher.internal.util.CypherExceptionFactory;
import scala.Option;

class Neo4jParserCompare {
    private static volatile Object result;
    private static final CypherExceptionFactory ERRORS = (status, message, position) -> new IllegalArgumentException(message);
    private static Object parse(String query) {
        return Cypher25AstParserFactory.apply(query, ERRORS, Option.empty()).statements();
    }
    public static void main(String[] args) throws Exception {
        for (String line : Files.readAllLines(Path.of(args[0]), StandardCharsets.UTF_8)) {
            String[] fields = line.split("\\t", 2);
            for (int i = 0; i < 5000; i++) result = parse(fields[1]);
            int n = 5000;
            for (int rep = 0; rep < 5; rep++) {
                long start = System.nanoTime();
                for (int i = 0; i < n; i++) result = parse(fields[1]);
                System.out.printf(java.util.Locale.ROOT, "%s\t%d\t%.2f%n", fields[0], rep, (System.nanoTime()-start)/(double)n);
            }
        }
    }
}
