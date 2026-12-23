package org.example.r86s;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;

import java.io.IOException;
import java.sql.SQLException;
import java.text.Normalizer;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

/** HTTP endpoints of the ja study app under /api/v1/ja/. All of them need the client traffic token. */
final class JaApi {
    static final String ROOT = "/api/v1/ja";
    private static final System.Logger LOG = System.getLogger(JaApi.class.getName());
    private static final String WORDS = ROOT + "/words";
    private static final Pattern WORD_PATH = Pattern.compile(Pattern.quote(WORDS) + "/([1-9][0-9]{0,17})(/practice)?");
    private static final Set<String> WORD_FIELDS = Set.of("term", "reading", "pos", "verbClass", "meaning", "example");
    private static final Set<String> ATTEMPT_FIELDS = Set.of("form", "answer", "expected", "correct");
    private static final int MAX_WORD_BODY = 8_192;
    private static final int MAX_PRACTICE_BODY = 32_768;
    private static final int MAX_QUERY_TEXT = 100;
    private static final long MAX_OFFSET = 1_000_000;

    private final ObjectMapper json;
    private final StatusReader status;
    private final JaStore store;

    JaApi(ObjectMapper json, StatusReader status, JaStore store) {
        this.json = json;
        this.status = status;
        this.store = store;
    }

    static boolean handles(String path) {
        return path.equals(ROOT) || path.startsWith(ROOT + "/");
    }

    void handle(HttpExchange exchange, String path) throws IOException {
        if (!status.clientTrafficAuthorized(exchange.getRequestHeaders().getFirst("Authorization"))) {
            exchange.getResponseHeaders().set("WWW-Authenticate", "Bearer");
            error(exchange, 401, "client_traffic_unauthorized");
            return;
        }
        var word = WORD_PATH.matcher(path);
        boolean single = word.matches();
        boolean practice = single && word.group(2) != null;
        Set<String> methods;
        if (path.equals(WORDS)) methods = Set.of("GET", "POST");
        else if (practice) methods = Set.of("POST");
        else if (single) methods = Set.of("PUT", "DELETE");
        else if (path.equals(ROOT + "/stats") || path.equals(ROOT + "/reviews")) methods = Set.of("GET");
        else {
            error(exchange, 404, "not_found");
            return;
        }
        String method = exchange.getRequestMethod();
        if (!methods.contains(method)) {
            exchange.getResponseHeaders().set("Allow", String.join(", ", methods.stream().sorted().toList()));
            error(exchange, 405, "method_not_allowed");
            return;
        }
        if (store == null) {
            error(exchange, 503, "history_disabled");
            return;
        }

        try {
            if (path.equals(WORDS) && method.equals("GET")) {
                words(exchange);
            } else if (path.equals(WORDS)) {
                MonitorApi.query(exchange, Set.of());
                respond(exchange, 201, store.add(readWord(exchange, 0)));
            } else if (practice) {
                MonitorApi.query(exchange, Set.of());
                practice(exchange, Long.parseLong(word.group(1)));
            } else if (single && method.equals("PUT")) {
                MonitorApi.query(exchange, Set.of());
                respond(exchange, 200, store.update(readWord(exchange, Long.parseLong(word.group(1)))));
            } else if (single) {
                MonitorApi.query(exchange, Set.of());
                store.delete(Long.parseLong(word.group(1)));
                exchange.getResponseHeaders().set("Cache-Control", "no-store");
                exchange.sendResponseHeaders(204, -1);
            } else if (path.endsWith("/stats")) {
                MonitorApi.query(exchange, Set.of());
                respond(exchange, 200, store.stats());
            } else {
                MonitorApi.query(exchange, Set.of());
                respond(exchange, 200, new JaStore.Page<>(store.reviews()));
            }
        } catch (IllegalArgumentException e) {
            respond(exchange, 400, Map.of("error", "invalid_request", "message", e.getMessage()));
        } catch (JaStore.Rejected e) {
            respond(exchange, e.status(), Map.of("error", e.code(), "message", e.getMessage()));
        } catch (SQLException e) {
            if (TrafficRuleStore.missingTable(e)) {
                error(exchange, 503, "ja_schema_missing");
            } else {
                LOG.log(System.Logger.Level.WARNING, "Ja study operation failed. Database error {0} ({1}).",
                        e.getErrorCode(), e.getSQLState());
                error(exchange, 503, "ja_unavailable");
            }
        }
    }

    private void words(HttpExchange exchange) throws IOException, SQLException {
        Map<String, String> query = MonitorApi.query(exchange, Set.of("query", "pos", "offset"));
        String text = text(query.get("query"), "query", MAX_QUERY_TEXT, false);
        String part = query.get("pos");
        if (part != null && !JaStore.PARTS.contains(part)) {
            throw new IllegalArgumentException("pos must be one of " + JaStore.PARTS);
        }
        long offset;
        try {
            offset = Long.parseLong(query.getOrDefault("offset", "0"));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("offset must be an integer", e);
        }
        if (offset < 0 || offset > MAX_OFFSET) {
            throw new IllegalArgumentException("offset must be between 0 and " + MAX_OFFSET);
        }
        respond(exchange, 200, new JaStore.Page<>(store.words(text, part, offset)));
    }

    private void practice(HttpExchange exchange, long wordId) throws IOException, SQLException, JaStore.Rejected {
        JsonNode input = body(exchange, MAX_PRACTICE_BODY);
        if (!input.isObject() || !Set.of("requestId", "attempts").equals(fieldNames(input))
                || !input.path("requestId").isTextual() || !input.path("attempts").isArray()) {
            throw new IllegalArgumentException("练习记录须包含 requestId 和 attempts");
        }
        UUID requestId;
        try {
            requestId = UUID.fromString(input.path("requestId").textValue());
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("requestId 须为 UUID", e);
        }
        JsonNode items = input.path("attempts");
        if (items.isEmpty() || items.size() > JaStore.FORMS.size()) {
            throw new IllegalArgumentException("attempts 须有 1 到 " + JaStore.FORMS.size() + " 项");
        }
        var attempts = new ArrayList<JaStore.Attempt>();
        var forms = new HashSet<String>();
        for (JsonNode item : items) {
            if (!item.isObject() || !ATTEMPT_FIELDS.containsAll(fieldNames(item))
                    || !item.path("form").isTextual() || !item.path("correct").isBoolean()
                    || !(item.path("answer").isTextual() || item.path("answer").isNull() || item.path("answer").isMissingNode())
                    || !item.path("expected").isTextual()) {
                throw new IllegalArgumentException("每项作答须包含 form、answer、expected、correct");
            }
            String form = item.path("form").textValue();
            if (!JaStore.FORMS.contains(form) || !forms.add(form)) {
                throw new IllegalArgumentException("变形代码无效或重复：" + form);
            }
            attempts.add(new JaStore.Attempt(form, text(item.path("answer").textValue(), "answer", 200, false),
                    text(item.path("expected").textValue(), "expected", 200, true), item.path("correct").booleanValue()));
        }
        store.recordPractice(wordId, List.copyOf(attempts), requestId);
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.sendResponseHeaders(204, -1);
    }

    private JaStore.Word readWord(HttpExchange exchange, long id) throws IOException {
        JsonNode input = body(exchange, MAX_WORD_BODY);
        if (!input.isObject() || !WORD_FIELDS.containsAll(fieldNames(input))) {
            throw new IllegalArgumentException("词条只接受 " + WORD_FIELDS + " 字段");
        }
        for (String field : WORD_FIELDS) {
            JsonNode value = input.path(field);
            if (!value.isMissingNode() && !value.isNull() && !value.isTextual()) {
                throw new IllegalArgumentException(field + " 须为文本");
            }
        }
        String part = input.path("pos").textValue();
        if (part == null || !JaStore.PARTS.contains(part)) {
            throw new IllegalArgumentException("pos 须为 " + JaStore.PARTS + " 之一");
        }
        String verbClass = input.path("verbClass").textValue();
        if ("VERB".equals(part) ? verbClass == null || !JaStore.VERB_CLASSES.contains(verbClass) : verbClass != null) {
            throw new IllegalArgumentException("动词须选择 " + JaStore.VERB_CLASSES + " 之一，其他词性不填 verbClass");
        }
        return new JaStore.Word(id, text(input.path("term").textValue(), "term", 100, true),
                text(input.path("reading").textValue(), "reading", 100, true), part, verbClass,
                text(input.path("meaning").textValue(), "meaning", 256, true),
                text(input.path("example").textValue(), "example", 1000, false));
    }

    private JsonNode body(HttpExchange exchange, int limit) throws IOException {
        byte[] body = exchange.getRequestBody().readNBytes(limit + 1);
        if (body.length > limit) throw new IllegalArgumentException("请求过大");
        try {
            JsonNode input = json.reader().with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION).readTree(body);
            if (input == null) throw new IllegalArgumentException("请输入有效 JSON");
            return input;
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("请输入有效 JSON", e);
        }
    }

    private static Set<String> fieldNames(JsonNode node) {
        var names = new HashSet<String>();
        node.fieldNames().forEachRemaining(names::add);
        return names;
    }

    /** Trims and NFC-normalizes like the desktop app; blank becomes null. */
    private static String text(String value, String field, int maxLength, boolean required) {
        String normalized = value == null || value.isBlank() ? null
                : Normalizer.normalize(value.strip(), Normalizer.Form.NFC);
        if (normalized == null && required) {
            throw new IllegalArgumentException(field + " 不能为空");
        }
        if (normalized != null && normalized.codePointCount(0, normalized.length()) > maxLength) {
            throw new IllegalArgumentException(field + " 最多 " + maxLength + " 个字符");
        }
        return normalized;
    }

    private void error(HttpExchange exchange, int code, String message) throws IOException {
        respond(exchange, code, Map.of("error", message));
    }

    private void respond(HttpExchange exchange, int code, Object payload) throws IOException {
        byte[] body = json.writeValueAsBytes(payload);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.sendResponseHeaders(code, body.length);
        exchange.getResponseBody().write(body);
    }
}
