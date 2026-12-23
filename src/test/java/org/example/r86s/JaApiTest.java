package org.example.r86s;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JaApiTest {
    private static final ObjectMapper JSON = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final String TOKEN = "j".repeat(64);
    private static final String KAKU = """
            {"term":"書く","reading":"かく","pos":"VERB","verbClass":"GODAN","meaning":" 写 "}
            """;

    @TempDir
    Path root;

    private AppConfig.Database database;
    private java.sql.Connection schema;
    private HttpServer server;
    private HttpClient client;
    private String base;

    @BeforeEach
    void start() throws Exception {
        Files.createDirectories(root.resolve("state"));
        Files.writeString(root.resolve("state/client-traffic.token"), TOKEN + "\n");
        database = new AppConfig.Database("jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=Oracle;DB_CLOSE_DELAY=-1", "sa", "");
        // H2 drops the check constraints it created once the creating session closes, so keep it open.
        schema = database.connect();
        try (var statement = schema.createStatement()) {
            for (String command : Files.readString(Path.of("sql/oracle-ja-schema.sql")).split(";")) {
                if (!command.strip().replaceAll("(?m)^--.*$", "").isBlank()) statement.execute(command);
            }
        }
        var store = new HistoryStore(database, "r86s", JSON, root.resolve("state"), "");
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v1/", new MonitorApi(JSON, new StatusReader(root.resolve("state"), JSON), store)::handle);
        server.start();
        client = HttpClient.newHttpClient();
        base = "http://127.0.0.1:" + server.getAddress().getPort() + "/api/v1/ja";
    }

    @AfterEach
    void stop() {
        client.close();
        server.stop(0);
        try {
            schema.close();
        } catch (java.sql.SQLException ignored) {
            // The in-memory database is discarded with the test.
        }
    }

    @Test
    void everyEndpointNeedsTheToken() throws Exception {
        assertEquals(401, send("GET", "/words", null, null).statusCode());
        assertEquals(401, send("POST", "/words", KAKU, null).statusCode());
        assertEquals(401, send("GET", "/stats", null, "Bearer " + "x".repeat(64)).statusCode());
        assertEquals(404, send("GET", "/unknown", null).statusCode());
        assertEquals(405, send("DELETE", "/words", null).statusCode());
    }

    @Test
    void wordsCanBeAddedSearchedUpdatedAndDeleted() throws Exception {
        var added = send("POST", "/words", KAKU);
        assertEquals(201, added.statusCode());
        JsonNode word = JSON.readTree(added.body());
        long id = word.path("id").asLong();
        assertTrue(id > 0);
        assertEquals("写", word.path("meaning").asText());
        assertEquals(409, send("POST", "/words", KAKU).statusCode());

        assertEquals(201, send("POST", "/words", """
                {"term":"本","reading":"ほん","pos":"NOUN","meaning":"书"}
                """).statusCode());
        assertEquals(2, items("/words").size());
        assertEquals(1, items("/words?pos=VERB").size());
        assertEquals("書く", items("/words?query=" + URLEncoder.encode("かく", StandardCharsets.UTF_8)).get(0).path("term").asText());
        assertEquals(0, items("/words?offset=5").size());

        var changed = send("PUT", "/words/" + id, KAKU.replace(" 写 ", "书写"));
        assertEquals(200, changed.statusCode());
        assertEquals("书写", JSON.readTree(changed.body()).path("meaning").asText());
        assertEquals(404, send("PUT", "/words/999", KAKU).statusCode());

        assertEquals(204, send("DELETE", "/words/" + id, null).statusCode());
        assertEquals(1, items("/words").size());
    }

    @Test
    void invalidWordsAreRejectedBeforeTheDatabase() throws Exception {
        assertEquals(400, send("POST", "/words", KAKU.replace("\"GODAN\"", "null")).statusCode());
        assertEquals(400, send("POST", "/words", KAKU.replace("\"VERB\"", "\"NOUN\"")).statusCode());
        assertEquals(400, send("POST", "/words", KAKU.replace("\"かく\"", "\"  \"")).statusCode());
        assertEquals(400, send("POST", "/words", KAKU.replace("\"meaning\"", "\"extra\":1,\"meaning\"")).statusCode());
        assertEquals(400, send("POST", "/words", "not json").statusCode());
        assertEquals(400, send("GET", "/words?pos=VERBS", null).statusCode());
        assertEquals(400, send("GET", "/words?offset=-1", null).statusCode());
    }

    @Test
    void practiceIsRecordedOnceAndCountsTowardStatsAndReviews() throws Exception {
        long verb = JSON.readTree(send("POST", "/words", KAKU).body()).path("id").asLong();
        String request = UUID.randomUUID().toString();
        String practice = """
                {"requestId":"%s","attempts":[
                  {"form":"TE","answer":"かいて","expected":"書いて","correct":true},
                  {"form":"NAI","answer":"かかない","expected":"書かない","correct":false},
                  {"form":"TA","answer":null,"expected":"書いた","correct":false}
                ]}
                """.formatted(request);
        assertEquals(204, send("POST", "/words/" + verb + "/practice", practice).statusCode());
        assertEquals(204, send("POST", "/words/" + verb + "/practice", practice).statusCode());
        assertEquals(409, send("POST", "/words/" + verb + "/practice", practice.replace("かいて", "かって")).statusCode());

        JsonNode stats = JSON.readTree(send("GET", "/stats", null).body());
        assertEquals(1, stats.path("collected").asLong());
        assertEquals(3, stats.path("attempted").asLong());
        assertEquals(1, stats.path("correct").asLong());
        assertEquals(1, stats.path("due").asLong());

        JsonNode reviews = items("/reviews");
        assertEquals(2, reviews.size());
        assertEquals("書く", reviews.get(0).path("word").path("term").asText());
        assertEquals(java.util.Set.of("NAI", "TA"), forms(reviews));

        long noun = JSON.readTree(send("POST", "/words", """
                {"term":"本","reading":"ほん","pos":"NOUN","meaning":"书"}
                """).body()).path("id").asLong();
        String fresh = practice.replace(request, UUID.randomUUID().toString());
        assertEquals(400, send("POST", "/words/" + noun + "/practice", fresh).statusCode());
        assertEquals(404, send("POST", "/words/999/practice", fresh).statusCode());
        assertEquals(400, send("POST", "/words/" + verb + "/practice", fresh.replace("\"NAI\"", "\"TE\"")).statusCode());
        assertEquals(400, send("POST", "/words/" + verb + "/practice", fresh.replace("\"TA\"", "\"XX\"")).statusCode());

        assertEquals(204, send("DELETE", "/words/" + verb, null).statusCode());
        assertEquals(0, JSON.readTree(send("GET", "/stats", null).body()).path("attempted").asLong());
    }

    @Test
    void missingTablesAreReported() throws Exception {
        // H2 drops the check constraints it created once the creating session closes, so keep it open.
        schema = database.connect();
        try (var statement = schema.createStatement()) {
            statement.execute("DROP TABLE ja_practice");
            statement.execute("DROP TABLE ja_word");
        }
        var response = send("GET", "/words", null);
        assertEquals(503, response.statusCode());
        assertEquals("ja_schema_missing", JSON.readTree(response.body()).path("error").asText());
    }

    private static java.util.Set<String> forms(JsonNode reviews) {
        var forms = new java.util.HashSet<String>();
        reviews.forEach(review -> forms.add(review.path("form").asText()));
        return forms;
    }

    private JsonNode items(String path) throws Exception {
        var response = send("GET", path, null);
        assertEquals(200, response.statusCode(), response.body());
        return JSON.readTree(response.body()).path("items");
    }

    private HttpResponse<String> send(String method, String path, String body) throws Exception {
        return send(method, path, body, "Bearer " + TOKEN);
    }

    private HttpResponse<String> send(String method, String path, String body, String authorization) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(base + path))
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
        if (body != null) request.header("Content-Type", "application/json");
        if (authorization != null) request.header("Authorization", authorization);
        return client.send(request.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }
}
