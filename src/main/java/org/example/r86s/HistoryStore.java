package org.example.r86s;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.example.r86s.BatchArchive.Batch;
import org.example.r86s.HistoryData.Event;
import org.example.r86s.HistoryData.EventCursor;
import org.example.r86s.HistoryData.EventDetail;
import org.example.r86s.HistoryData.EventSummary;
import org.example.r86s.HistoryData.Metric;
import org.example.r86s.HistoryData.Window;
import org.example.r86s.NetworkData.Counter;

import java.io.IOException;
import java.io.StringReader;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

final class HistoryStore {
    private static final int JDBC_GROUP_SIZE = 256;
    private static final int DIRECT_JSON_BYTES = 3900;
    private static final int FETCH_ROWS = 1_000;
    private static final long EXPIRE_STEP_MS = 3_600_000L;
    private static final String INSERT_SAMPLE = """
            MERGE INTO r86s_sample d
            USING (SELECT CAST(? AS VARCHAR2(128)) host_id, CAST(? AS VARCHAR2(32)) sample_id FROM dual) s
            ON (d.host_id = s.host_id AND d.sample_id = s.sample_id)
            WHEN NOT MATCHED THEN INSERT (
                host_id, sample_id, sampled_ms, window_ms, boot_id, cpu_pct, iowait_pct, load1,
                mem_avail, swap_total, swap_free, temperature, overlay_free, docker_free, archive_free,
                disk_await, conntrack_pct, wan_up, eth0_up, eth2_up, has_errors,
                flow_state, proxy_rx_bytes, proxy_tx_bytes, proxy_source, detail_json
            ) VALUES (s.host_id, s.sample_id, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;
    private static final String INSERT_COUNTER = """
            INSERT INTO r86s_if_counter
                (host_id, sampled_ms, sample_id, if_name, counter_id, ifindex, rx_bytes, tx_bytes)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """;
    private static final String INSERT_FLOW = """
            INSERT INTO r86s_flow
                (host_id, window_ms, scope, region, route, client_ip, client_mac, client_hostname,
                 target_ip, target_port, protocol, target_name, target_name_source, rx_bytes, tx_bytes)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;
    private static final String INSERT_EVENT = """
            MERGE INTO r86s_log_event d
            USING (SELECT CAST(? AS VARCHAR2(128)) host_id, CAST(? AS VARCHAR2(64)) event_id FROM dual) s
            ON (d.host_id = s.host_id AND d.event_id = s.event_id)
            WHEN NOT MATCHED THEN INSERT (
                host_id, event_id, observed_ms, category, event_type, severity, log_source, preview, record_json
            ) VALUES (s.host_id, s.event_id, ?, ?, ?, ?, ?, ?, ?)
            """;
    private static final String WINDOWS = """
            SELECT window_ms, COUNT(*) sample_count, SUM(has_errors) error_samples,
                AVG(cpu_pct) cpu_avg, MAX(cpu_pct) cpu_max, MAX(iowait_pct) iowait_max,
                MIN(mem_avail) mem_min, MAX(temperature) temp_max, MIN(overlay_free) overlay_min,
                MIN(docker_free) docker_min, MIN(archive_free) archive_min, MAX(disk_await) await_max,
                MAX(conntrack_pct) conntrack_max, SUM(1 - wan_up) wan_down,
                SUM(1 - eth0_up) eth0_down, SUM(1 - eth2_up) eth2_down,
                MAX(CASE WHEN load1 >= 0 THEN load1 END) load1_max,
                MAX(CASE WHEN swap_free BETWEEN 0 AND swap_total THEN swap_total - swap_free END) swap_used_max,
                MAX(CASE WHEN swap_total >= 0 THEN swap_total END) swap_total_max
            FROM r86s_sample
            WHERE host_id = ? AND sampled_ms >= ? AND sampled_ms < ?
            GROUP BY window_ms
            """;
    // A sample without the interface still returns a row, so the gap ends the counter comparison.
    private static final String INTERFACE_COUNTERS = """
            SELECT s.sampled_ms, s.boot_id, c.counter_id, c.ifindex, c.rx_bytes, c.tx_bytes
            FROM r86s_sample s
            LEFT JOIN r86s_if_counter c ON c.host_id = s.host_id AND c.sampled_ms = s.sampled_ms
                AND c.sample_id = s.sample_id AND c.if_name = ?
            WHERE s.host_id = ? AND s.sampled_ms >= ? AND s.sampled_ms < ?
            ORDER BY s.sampled_ms, s.sample_id
            """;
    private static final String FLOW_SAMPLES = """
            SELECT window_ms, COUNT(*) sample_count, SUM(flow_state) partial_count
            FROM r86s_sample
            WHERE host_id = ? AND sampled_ms >= ? AND sampled_ms < ? AND flow_state IS NOT NULL
            GROUP BY window_ms
            """;
    private static final String CLIENT_FLOWS = """
            SELECT window_ms, client_ip, client_mac, client_hostname, region, route,
                MAX(CASE WHEN target_name_source = 'tunnel' THEN 'tunnel' END) name_source,
                SUM(rx_bytes) rx, SUM(tx_bytes) tx
            FROM r86s_flow
            WHERE host_id = ? AND window_ms >= ? AND window_ms < ? AND scope = ?
            GROUP BY window_ms, client_ip, client_mac, client_hostname, region, route
            ORDER BY window_ms DESC, client_ip
            """;
    private static final String DESTINATION_FLOWS = """
            SELECT client_ip, client_mac, client_hostname, region, route,
                target_ip, target_port, protocol, target_name, target_name_source,
                SUM(rx_bytes) rx, SUM(tx_bytes) tx
            FROM r86s_flow
            WHERE host_id = ? AND window_ms >= ? AND window_ms < ? AND scope = ?
            GROUP BY client_ip, client_mac, client_hostname, region, route,
                target_ip, target_port, protocol, target_name, target_name_source
            ORDER BY SUM(rx_bytes + tx_bytes) DESC
            """;
    private static final String AWS_USAGE = """
            SELECT COUNT(proxy_source) covered_samples,
                COUNT(CASE WHEN proxy_source <> 'counter' THEN 1 END) partial_samples,
                COUNT(CASE WHEN proxy_source = 'estimate' THEN 1 END) estimated_samples,
                COUNT(DISTINCT CASE WHEN proxy_source IS NOT NULL THEN window_ms END) covered_windows,
                SUM(proxy_rx_bytes) rx, SUM(proxy_tx_bytes) tx
            FROM r86s_sample
            WHERE host_id = ? AND sampled_ms >= ? AND sampled_ms < ?
            """;
    private static final String EVENT_COLUMNS = "event_id, observed_ms, category, event_type, severity, log_source, preview";

    private final AppConfig.Database database;
    private final String host;
    private final ObjectMapper json;
    private final Path state;
    private final TrafficRuleStore trafficRules;
    private final JaStore ja;

    HistoryStore(AppConfig.Database database, String host, ObjectMapper json) {
        this(database, host, json, null);
    }

    HistoryStore(AppConfig.Database database, String host, ObjectMapper json, Path state) {
        this.database = database;
        this.host = host;
        this.json = json;
        this.state = state;
        this.trafficRules = new TrafficRuleStore(database, host);
        this.ja = new JaStore(database);
    }

    Connection connect() throws SQLException {
        return database.connect();
    }

    JaStore ja() {
        return ja;
    }

    TrafficRuleStore trafficRules() {
        return trafficRules;
    }

    Map<String, String> importedBatches(Connection connection, String firstId) throws SQLException {
        Map<String, String> batches = new HashMap<>();
        try (PreparedStatement sql = connection.prepareStatement("""
                SELECT batch_id, sha256 FROM r86s_batch WHERE host_id = ? AND batch_id >= ?
                """)) {
            sql.setString(1, host);
            sql.setString(2, firstId);
            try (ResultSet rows = sql.executeQuery()) {
                while (rows.next()) {
                    batches.put(rows.getString(1), rows.getString(2));
                }
            }
        }
        return batches;
    }

    /** Stores a confirmed batch in one transaction and returns how many of its events were kept. */
    int writeBatch(Connection connection, Batch batch) throws SQLException {
        if (connection.getAutoCommit()) {
            throw new SQLException("Archive writes require a transaction");
        }
        List<Event> events = batch.storedEvents();
        try {
            // Counters and flows have no identity of their own, so add them only along with a new sample.
            List<Metric> samples = writeSamples(connection, batch.metrics());
            writeCounters(connection, samples);
            writeFlows(connection, ClientTraffic.summarize(samples));
            writeEvents(connection, events);
            try (PreparedStatement sql = connection.prepareStatement("""
                    INSERT INTO r86s_batch
                        (host_id, batch_id, sha256, sealed_ms, imported_ms, event_count, stored_event_count, sample_count)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """)) {
                sql.setString(1, host);
                sql.setString(2, batch.id());
                sql.setString(3, batch.checksum());
                sql.setLong(4, batch.sealedMs());
                sql.setLong(5, System.currentTimeMillis());
                sql.setInt(6, batch.events().size());
                sql.setInt(7, events.size());
                sql.setInt(8, batch.metrics().size());
                sql.executeUpdate();
            }
            connection.commit();
            return events.size();
        } catch (SQLException | RuntimeException e) {
            rollback(connection, e);
            throw e;
        }
    }

    boolean containsAll(Connection connection, boolean metrics, Set<String> ids) throws SQLException {
        String table = metrics ? "r86s_sample" : "r86s_log_event";
        String key = metrics ? "sample_id" : "event_id";
        String placeholders = String.join(",", Collections.nCopies(ids.size(), "?"));
        String query = "SELECT " + key + " FROM " + table + " WHERE host_id = ? AND " + key
                + " IN (" + placeholders + ")";
        Set<String> missing = new HashSet<>(ids);
        try (PreparedStatement sql = connection.prepareStatement(query)) {
            sql.setString(1, host);
            int i = 2;
            for (String id : ids) {
                sql.setString(i++, id);
            }
            try (ResultSet rows = sql.executeQuery()) {
                while (rows.next()) {
                    missing.remove(rows.getString(1));
                }
            }
        }
        return missing.isEmpty();
    }

    /**
     * Deletes expired rows an hour at a time and commits each step. After a long outage, a single statement would
     * exceed the read timeout and never make progress.
     */
    void expireHistory(Connection connection, long cutoff) throws SQLException {
        // Keep a window's flows until all of its samples have expired.
        deleteOlder(connection, "r86s_flow", "window_ms", HistoryData.windowStart(cutoff));
        deleteOlder(connection, "r86s_if_counter", "sampled_ms", cutoff);
        deleteOlder(connection, "r86s_sample", "sampled_ms", cutoff);
        deleteOlder(connection, "r86s_log_event", "observed_ms", cutoff);
        deleteOlder(connection, "r86s_batch", "sealed_ms", cutoff);
    }

    private void deleteOlder(Connection connection, String table, String time, long cutoff) throws SQLException {
        String rows = " FROM " + table + " WHERE host_id = ? AND " + time;
        try (PreparedStatement oldest = connection.prepareStatement("SELECT MIN(" + time + ")" + rows + " < ?");
             PreparedStatement delete = connection.prepareStatement("DELETE" + rows + " >= ? AND " + time + " < ?")) {
            oldest.setString(1, host);
            oldest.setLong(2, cutoff);
            long from;
            try (ResultSet row = oldest.executeQuery()) {
                row.next();
                from = row.getLong(1);
                if (row.wasNull()) {
                    return;
                }
            }
            delete.setString(1, host);
            while (from < cutoff) {
                long to = Math.min(from + EXPIRE_STEP_MS, cutoff);
                delete.setLong(2, from);
                delete.setLong(3, to);
                delete.executeUpdate();
                connection.commit();
                from = to;
            }
        } catch (SQLException e) {
            rollback(connection, e);
            throw e;
        }
    }

    private static void rollback(Connection connection, Exception error) {
        try {
            connection.rollback();
        } catch (SQLException e) {
            error.addSuppressed(e);
        }
    }

    /** Returns the samples that were not stored before. */
    private List<Metric> writeSamples(Connection connection, List<Metric> samples) throws SQLException {
        List<Metric> added = new ArrayList<>();
        try (PreparedStatement sql = connection.prepareStatement(INSERT_SAMPLE)) {
            sql.setString(1, host);
            for (Metric row : samples) {
                var traffic = row.traffic();
                sql.setString(2, row.id());
                sql.setLong(3, row.time());
                sql.setLong(4, HistoryData.windowStart(row.time()));
                sql.setString(5, row.bootId());
                numbers(sql, 6, row.cpu(), row.ioWait(), row.load1(), row.memoryAvailable(), row.swapTotal(),
                        row.swapFree(), row.temperature(), row.overlayFree(), row.dockerFree(), row.archiveFree(),
                        row.diskAwait(), row.conntrackPercent(), bit(row.wanUp()), bit(row.eth0Up()), bit(row.eth2Up()),
                        row.hasErrors() ? 1 : 0, traffic.flowState(), traffic.proxyRx(), traffic.proxyTx());
                sql.setString(25, traffic.proxySource());
                setJson(sql, 26, row.detailJson());
                if (sql.executeUpdate() == 1) {
                    added.add(row);
                }
            }
        }
        return added;
    }

    private void writeCounters(Connection connection, List<Metric> samples) throws SQLException {
        record Row(String sampleId, String name, Counter counter) {
        }
        List<Row> rows = new ArrayList<>();
        for (Metric sample : samples) {
            sample.counters().forEach((name, counter) -> rows.add(new Row(sample.id(), name, counter)));
        }
        writeRows(connection, INSERT_COUNTER, rows, (sql, row) -> {
            Counter counter = row.counter();
            sql.setLong(2, counter.time());
            sql.setString(3, row.sampleId());
            sql.setString(4, row.name());
            sql.setString(5, counter.counterId());
            numbers(sql, 6, counter.ifindex(), counter.rx(), counter.tx());
        });
    }

    private void writeFlows(Connection connection, List<ClientTraffic.WindowFlow> flows) throws SQLException {
        writeRows(connection, INSERT_FLOW, flows, (sql, row) -> {
            var flow = row.flow();
            var target = flow.target();
            sql.setLong(2, row.window());
            sql.setString(3, flow.scope());
            sql.setString(4, target.region());
            sql.setString(5, target.route());
            sql.setString(6, flow.clientIp());
            sql.setString(7, flow.clientMac());
            sql.setString(8, flow.clientHostname());
            sql.setString(9, target.ip());
            numbers(sql, 10, target.port());
            sql.setString(11, target.protocol());
            sql.setString(12, target.name());
            sql.setString(13, target.nameSource());
            numbers(sql, 14, flow.rx(), flow.tx());
        });
    }

    private void writeEvents(Connection connection, List<Event> events) throws SQLException {
        try (PreparedStatement sql = connection.prepareStatement(INSERT_EVENT)) {
            sql.setString(1, host);
            for (Event row : events) {
                sql.setString(2, row.id());
                sql.setLong(3, row.time());
                sql.setString(4, row.category());
                sql.setString(5, row.type());
                sql.setString(6, row.severity());
                sql.setString(7, row.source());
                sql.setString(8, row.preview());
                setJson(sql, 9, row.recordJson());
                sql.executeUpdate();
            }
        }
    }

    private static void setJson(PreparedStatement sql, int index, String json) throws SQLException {
        if (fitsDirectBind(json)) {
            sql.setString(index, json);
        } else {
            sql.setClob(index, new StringReader(json), json.length());
        }
    }

    private <T> void writeRows(Connection connection, String query, List<T> rows, RowBinder<T> binder)
            throws SQLException {
        try (PreparedStatement sql = connection.prepareStatement(query)) {
            sql.setString(1, host);
            int pending = 0;
            for (T row : rows) {
                binder.bind(sql, row);
                sql.addBatch();
                pending++;
                if (pending == JDBC_GROUP_SIZE) {
                    flushRows(sql, pending);
                    pending = 0;
                }
            }
            flushRows(sql, pending);
        }
    }

    private static void flushRows(PreparedStatement statement, int pending) throws SQLException {
        if (pending == 0) {
            return;
        }
        int[] counts = statement.executeBatch();
        if (counts.length != pending) {
            throw new SQLException("Incomplete JDBC update count for archive rows");
        }
        for (int count : counts) {
            if (count == Statement.EXECUTE_FAILED) {
                throw new SQLException("A row failed in the JDBC group");
            }
        }
    }

    private static boolean fitsDirectBind(String json) {
        if (json.length() > DIRECT_JSON_BYTES) {
            return false;
        }
        int bytes = 0;
        for (int i = 0; i < json.length(); i++) {
            char ch = json.charAt(i);
            // Count surrogate halves separately to cover the legacy Oracle UTF8 encoding too.
            bytes += ch < 0x80 ? 1 : ch < 0x800 ? 2 : 3;
            if (bytes > DIRECT_JSON_BYTES) {
                return false;
            }
        }
        return true;
    }

    @FunctionalInterface
    private interface RowBinder<T> {
        void bind(PreparedStatement statement, T row) throws SQLException;
    }

    List<Window> windows(long from, long to) throws SQLException {
        Map<Long, Window> found = new HashMap<>();
        try (Connection connection = connect(); PreparedStatement sql = connection.prepareStatement(WINDOWS)) {
            bindRange(sql, 1, from, to);
            try (ResultSet rows = sql.executeQuery()) {
                while (rows.next()) {
                    long start = rows.getLong("window_ms");
                    found.put(start, new Window(HistoryData.iso(start), rows.getInt("sample_count"),
                            rows.getInt("error_samples"), decimal(rows, "cpu_avg"), decimal(rows, "cpu_max"),
                            decimal(rows, "iowait_max"), whole(rows, "mem_min"), decimal(rows, "temp_max"),
                            whole(rows, "overlay_min"), whole(rows, "docker_min"), whole(rows, "archive_min"),
                            decimal(rows, "await_max"), decimal(rows, "conntrack_max"), count(rows, "wan_down"),
                            count(rows, "eth0_down"), count(rows, "eth2_down"),
                            decimal(rows, "load1_max"), whole(rows, "swap_used_max"), whole(rows, "swap_total_max")));
                }
            }
        }
        List<Window> windows = new ArrayList<>();
        for (long start = HistoryData.windowStart(from); start < to; start += HistoryData.WINDOW_MS) {
            Window window = found.get(start);
            windows.add(window == null ? Window.empty(start) : window);
        }
        return windows;
    }

    List<NetworkData.TrafficWindow> traffic(long from, long to, String name) throws SQLException {
        var traffic = new NetworkData.TrafficAccumulator(from, to);
        try (Connection connection = connect(); PreparedStatement sql = connection.prepareStatement(INTERFACE_COUNTERS)) {
            sql.setString(1, name);
            bindRange(sql, 2, from, to);
            try (ResultSet rows = sql.executeQuery()) {
                while (rows.next()) {
                    Long rx = whole(rows, "rx_bytes");
                    traffic.accept(rx == null ? null : new Counter(rows.getLong("sampled_ms"), rows.getString("boot_id"),
                            rows.getString("counter_id"), whole(rows, "ifindex"), rx, rows.getLong("tx_bytes")));
                }
            }
        }
        return traffic.windows();
    }

    ClientTraffic.Response clientTraffic(long from, long to, ClientTraffic.Filters filters) throws SQLException {
        var traffic = new ClientTraffic.Accumulator(from, to, filters, new TrafficServices(state, trafficRules.forTraffic()));
        // Flows are stored per window. A range that starts or ends inside a window covers all of it.
        long start = HistoryData.windowStart(from);
        long end = HistoryData.windowStart(to - 1) + HistoryData.WINDOW_MS;
        try (Connection connection = connect()) {
            try (PreparedStatement sql = connection.prepareStatement(FLOW_SAMPLES)) {
                bindRange(sql, 1, start, end);
                try (ResultSet rows = sql.executeQuery()) {
                    while (rows.next()) {
                        traffic.addSamples(rows.getLong("window_ms"), rows.getInt("sample_count"), rows.getInt("partial_count"));
                    }
                }
            }
            try (PreparedStatement sql = connection.prepareStatement(CLIENT_FLOWS)) {
                bindRange(sql, 1, start, end);
                sql.setString(4, filters.scope());
                try (ResultSet rows = sql.executeQuery()) {
                    while (rows.next()) {
                        traffic.addClient(rows.getLong("window_ms"), flow(rows, filters.scope(), new ClientTraffic.Target(
                                null, null, null, rows.getString("name_source"), null,
                                rows.getString("region"), rows.getString("route"))));
                    }
                }
            }
            try (PreparedStatement sql = connection.prepareStatement(DESTINATION_FLOWS)) {
                bindRange(sql, 1, start, end);
                sql.setString(4, filters.scope());
                try (ResultSet rows = sql.executeQuery()) {
                    while (rows.next()) {
                        traffic.addDestination(flow(rows, filters.scope(), new ClientTraffic.Target(
                                rows.getString("target_ip"), count(rows, "target_port"), rows.getString("target_name"),
                                rows.getString("target_name_source"), rows.getString("protocol"),
                                rows.getString("region"), rows.getString("route"))));
                    }
                }
            }
        } catch (ArithmeticException e) {
            throw new SQLException("Invalid archived client traffic", e);
        }
        return traffic.response();
    }

    private static ClientTraffic.Flow flow(ResultSet rows, String scope, ClientTraffic.Target target) throws SQLException {
        return new ClientTraffic.Flow(scope, rows.getString("client_ip"), rows.getString("client_mac"),
                rows.getString("client_hostname"), target, rows.getLong("rx"), rows.getLong("tx"));
    }

    ClientTraffic.AwsUsage awsUsage(long from, long to) throws SQLException {
        try (Connection connection = connect(); PreparedStatement sql = connection.prepareStatement(AWS_USAGE)) {
            bindRange(sql, 1, from, to);
            try (ResultSet row = sql.executeQuery()) {
                row.next();
                return ClientTraffic.AwsUsage.of(from, to, row.getLong("rx"), row.getLong("tx"),
                        row.getInt("covered_samples"), row.getInt("partial_samples"),
                        row.getInt("estimated_samples"), row.getInt("covered_windows"));
            }
        } catch (ArithmeticException e) {
            throw new SQLException("Invalid archived AWS usage", e);
        }
    }

    private void bindRange(PreparedStatement sql, int first, long from, long to) throws SQLException {
        sql.setString(first, host);
        sql.setLong(first + 1, from);
        sql.setLong(first + 2, to);
        sql.setFetchSize(FETCH_ROWS);
    }

    EventResults events(long from, long to, String type, EventCursor cursor, int limit, boolean all) throws SQLException {
        String query = "SELECT " + EVENT_COLUMNS + " FROM r86s_log_event WHERE host_id = ? AND observed_ms >= ? AND observed_ms < ?"
                + (type == null ? (all ? "" : " AND event_type <> 'other'") : " AND event_type = ?")
                + (cursor == null ? "" : " AND (observed_ms < ? OR (observed_ms = ? AND event_id < ?))")
                + " ORDER BY observed_ms DESC, event_id DESC FETCH FIRST ? ROWS ONLY";
        List<EventSummary> items = new ArrayList<>();
        EventCursor next = null;
        try (Connection connection = connect(); PreparedStatement sql = connection.prepareStatement(query)) {
            int i = 1;
            sql.setString(i++, host);
            sql.setLong(i++, from);
            sql.setLong(i++, to);
            if (type != null) {
                sql.setString(i++, type);
            }
            if (cursor != null) {
                sql.setLong(i++, cursor.time());
                sql.setLong(i++, cursor.time());
                sql.setString(i++, cursor.id());
            }
            sql.setInt(i, limit + 1);
            try (ResultSet rows = sql.executeQuery()) {
                while (rows.next()) {
                    if (items.size() == limit) {
                        return new EventResults(items, next);
                    }
                    items.add(eventSummary(rows));
                    next = new EventCursor(rows.getLong("observed_ms"), rows.getString("event_id"));
                }
            }
        }
        return new EventResults(items, null);
    }

    EventDetail event(String id) throws SQLException, IOException {
        String query = "SELECT " + EVENT_COLUMNS + ", record_json FROM r86s_log_event WHERE host_id = ? AND event_id = ?";
        try (Connection connection = connect(); PreparedStatement sql = connection.prepareStatement(query)) {
            sql.setString(1, host);
            sql.setString(2, id);
            try (ResultSet row = sql.executeQuery()) {
                if (!row.next()) {
                    return null;
                }
                JsonNode record = json.readTree(row.getString("record_json"));
                String raw = record.path("raw").textValue();
                if (raw == null) {
                    raw = record.path("snapshot").toString();
                }
                return new EventDetail(eventSummary(row), raw, record);
            }
        }
    }

    private static EventSummary eventSummary(ResultSet row) throws SQLException {
        return new EventSummary(row.getString("event_id"), HistoryData.iso(row.getLong("observed_ms")),
                row.getString("category"), row.getString("event_type"), row.getString("severity"),
                row.getString("log_source"), row.getString("preview"));
    }

    private static void numbers(PreparedStatement sql, int first, Number... values) throws SQLException {
        for (Number value : values) {
            sql.setObject(first++, value, Types.NUMERIC);
        }
    }

    private static Integer bit(Boolean bool) {
        return bool == null ? null : (bool ? 1 : 0);
    }

    private static Double decimal(ResultSet rows, String key) throws SQLException {
        double value = rows.getDouble(key);
        return rows.wasNull() ? null : value;
    }

    private static Long whole(ResultSet rows, String key) throws SQLException {
        long value = rows.getLong(key);
        return rows.wasNull() ? null : value;
    }

    private static Integer count(ResultSet rows, String key) throws SQLException {
        int value = rows.getInt(key);
        return rows.wasNull() ? null : value;
    }

    record EventResults(List<EventSummary> items, EventCursor next) {
    }
}
