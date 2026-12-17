import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;

// Private batch driver. Executors compute immutable candidate bytes. The Go
// publisher owns bucket writes, retries, manifest sealing and query visibility.
public final class SparkProjectionService {
    private static final int BATCH_SIZE = 6;
    private static final int TASK_BYTES = 1 << 20;
    private static final int RESULT_BYTES = (12 << 20) + Integer.BYTES;
    private static final ObjectMapper JSON = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        String token = System.getenv("COLLECTION_SPARK_PREPARATION_TOKEN");
        if (token == null || token.length() < 24) {
            throw new IllegalArgumentException("Spark preparation token is required");
        }
        byte[] expected = ("Bearer " + token).getBytes(StandardCharsets.UTF_8);
        SparkSession spark = SparkSession.builder().appName("ConstructDB projection preparation").getOrCreate();
        spark.sparkContext().setLogLevel("WARN");
        JavaSparkContext work = JavaSparkContext.fromSparkContext(spark.sparkContext());
        HttpServer server = HttpServer.create(new InetSocketAddress(8095), 2);
        var counts = new SparkCountService();
        // A long count reduction must not queue typed requests behind it.
        // Keep one active request per lane, including retries after disconnect.
        for (String lane : List.of("prepare", "counts")) {
            var slot = new Semaphore(1);
            server.createContext("/"+lane, request -> {
                if (!slot.tryAcquire()) {
                    try (request) { request.sendResponseHeaders(503,-1); }
                    return;
                }
                try {
                    work.setLocalProperty("spark.scheduler.pool",lane);
                    serve(request, work, expected, spark, counts);
                } finally {
                    work.setLocalProperty("spark.scheduler.pool",null);
                    slot.release();
                }
            });
        }
        server.setExecutor(Executors.newFixedThreadPool(2));
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            server.stop(0);
            spark.stop();
        }));
        server.start();
    }

    private static void serve(HttpExchange request, JavaSparkContext work, byte[] expected, SparkSession spark, SparkCountService counts) throws IOException {
        try (request) {
            String supplied = request.getRequestHeaders().getFirst("Authorization");
            if (supplied == null || !MessageDigest.isEqual(expected, supplied.getBytes(StandardCharsets.UTF_8))) {
                request.sendResponseHeaders(401, -1);
                return;
            }
            if (request.getRequestMethod().equals("POST") && request.getRequestURI().getPath().equals("/counts")) {
                byte[] input = request.getRequestBody().readNBytes(TASK_BYTES+1);
                if (input.length>TASK_BYTES) { request.sendResponseHeaders(413,-1); return; }
                counts.serve(request,spark,input,JSON.readTree(input));
                return;
            }
            if (!request.getRequestMethod().equals("POST") || !request.getRequestURI().getPath().equals("/prepare")) {
                request.sendResponseHeaders(404, -1);
                return;
            }
            int bound = BATCH_SIZE * (2 * TASK_BYTES + 8);
            byte[] body = request.getRequestBody().readNBytes(bound + 1);
            if (body.length > bound) {
                request.sendResponseHeaders(413, -1);
                return;
            }
            JsonNode items = JSON.readTree(body);
            if (items == null || !items.isArray() || items.isEmpty() || items.size() > BATCH_SIZE) {
                request.sendResponseHeaders(400, -1);
                return;
            }
            List<String> tasks = new ArrayList<>(items.size());
            for (JsonNode item : items) {
                if (!item.isTextual() || item.textValue().getBytes(StandardCharsets.UTF_8).length > TASK_BYTES) {
                    request.sendResponseHeaders(400, -1);
                    return;
                }
                tasks.add(item.textValue());
            }
            List<byte[]> prepared;
            long start = System.nanoTime();
            try {
                prepared = work.parallelize(tasks, tasks.size()).map(SparkProjectionService::prepare).collect();
            } catch (Exception failure) {
                // Spark errors can contain storage locations and task payloads.
                System.err.println("PROJECTION_BATCH_FAILED class=" + failure.getClass().getSimpleName());
                request.sendResponseHeaders(503, -1);
                return;
            }
            request.getResponseHeaders().set("Content-Type", "application/octet-stream");
            request.sendResponseHeaders(200, 0);
            try (OutputStream output = request.getResponseBody()) {
                for (byte[] result : prepared) {
                    output.write(result);
                }
            }
            System.out.printf("PROJECTION_BATCH_OK units=%d elapsed_ms=%d%n", tasks.size(), (System.nanoTime() - start) / 1_000_000);
        }
    }

    private static byte[] prepare(String task) throws Exception {
        Process child = new ProcessBuilder("timeout", "30", "/usr/local/bin/json-collections", "prepare-projection-unit")
            .redirectError(ProcessBuilder.Redirect.INHERIT).start();
        try {
            try (OutputStream input = child.getOutputStream()) {
                input.write(task.getBytes(StandardCharsets.UTF_8));
            }
            byte[] result = child.getInputStream().readNBytes(RESULT_BYTES + 1);
            if (result.length == 0 || result.length > RESULT_BYTES || child.waitFor() != 0) {
                throw new IOException("Projection executor did not produce a bounded result");
            }
            return result;
        } finally {
            child.destroyForcibly();
        }
    }
}
