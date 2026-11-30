package com.ttcintelligence.delaypredictor;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * JDBC helper that loads every reference table the delay predictor needs into
 * one {@link ReferenceData} snapshot. Connection settings come from the
 * DB_HOST, DB_PORT, DB_NAME, DB_USER and DB_PASSWORD environment variables.
 *
 * <p>Nothing here is queried per window any more. All of it is static GTFS that
 * only changes when the loader is re-run, so it is read in bulk at startup and
 * on a periodic refresh, never on the stream thread's hot path.
 *
 * <p>Each table is loaded independently: if one query fails (for example the
 * per-direction headway table doesn't exist yet because the loader hasn't been
 * re-run), that map comes back empty and the rest still load.
 */
public class TimescaleDBClient implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(TimescaleDBClient.class);

    private static final String TRIP_DIRECTIONS_QUERY =
            "SELECT trip_id, direction_id FROM trips WHERE direction_id IS NOT NULL";
    private static final String TRIP_SHAPES_QUERY =
            "SELECT trip_id, shape_id FROM trips WHERE shape_id IS NOT NULL AND shape_id <> ''";
    private static final String TRAVEL_TIMES_QUERY =
            "SELECT route_id, direction_id, travel_minutes FROM route_travel_times";
    private static final String DIRECTION_HEADWAYS_QUERY =
            "SELECT route_id, direction_id, hour_of_day, scheduled_headway_minutes "
                    + "FROM scheduled_headways_by_direction";
    private static final String ROUTE_HEADWAYS_QUERY =
            "SELECT route_id, hour_of_day, scheduled_headway_minutes FROM scheduled_headways";
    private static final String SHAPE_STOPS_QUERY =
            "SELECT shape_id, stop_sequence, stop_id FROM shape_stops";
    private static final String TRUNK_STOPS_QUERY =
            "SELECT route_id, direction_id, stop_id FROM route_stops "
                    + "ORDER BY route_id, direction_id, stop_sequence";

    private final HikariDataSource dataSource;

    public TimescaleDBClient() {
        String host = env("DB_HOST", "localhost");
        String port = env("DB_PORT", "5432");
        String name = env("DB_NAME", "ttc_intelligence");

        HikariConfig config = new HikariConfig();
        config.setJdbcUrl("jdbc:postgresql://" + host + ":" + port + "/" + name);
        config.setUsername(env("DB_USER", "ttc"));
        config.setPassword(env("DB_PASSWORD", "ttc"));
        config.setMaximumPoolSize(2);
        config.setPoolName("timescaledb");
        this.dataSource = new HikariDataSource(config);
        log.info("TimescaleDB pool created for jdbc:postgresql://{}:{}/{}", host, port, name);
    }

    /** Loads every reference table into one immutable snapshot. */
    public ReferenceData loadReferenceData() {
        Map<String, Integer> tripDirections = new HashMap<>(200_000);
        query("trip directions", TRIP_DIRECTIONS_QUERY,
                rs -> tripDirections.put(rs.getString(1), rs.getInt(2)));

        Map<String, String> tripShapes = new HashMap<>(200_000);
        query("trip shapes", TRIP_SHAPES_QUERY,
                rs -> tripShapes.put(rs.getString(1), rs.getString(2)));

        Map<String, Double> travelTimes = new HashMap<>();
        query("route travel times", TRAVEL_TIMES_QUERY,
                rs -> travelTimes.put(rs.getString(1) + ":" + rs.getInt(2), rs.getDouble(3)));

        Map<String, Double> directionHeadways = new HashMap<>();
        query("per-direction scheduled headways", DIRECTION_HEADWAYS_QUERY,
                rs -> directionHeadways.put(
                        rs.getString(1) + ":" + rs.getInt(2) + ":" + rs.getInt(3), rs.getDouble(4)));

        Map<String, Double> routeHeadways = new HashMap<>();
        query("route scheduled headways", ROUTE_HEADWAYS_QUERY,
                rs -> routeHeadways.put(rs.getString(1) + ":" + rs.getInt(2), rs.getDouble(3)));

        Map<String, Map<Integer, String>> shapeStops = new HashMap<>();
        query("shape stop patterns", SHAPE_STOPS_QUERY,
                rs -> shapeStops.computeIfAbsent(rs.getString(1), k -> new HashMap<>())
                        .put(rs.getInt(2), rs.getString(3)));

        // route_stops rows arrive ordered by stop_sequence, so insertion order
        // is the order along the main path and the running size is the position.
        Map<String, Map<String, Integer>> trunkPositions = new HashMap<>();
        query("route main paths", TRUNK_STOPS_QUERY, rs -> {
            Map<String, Integer> path = trunkPositions.computeIfAbsent(
                    rs.getString(1) + ":" + rs.getInt(2), k -> new LinkedHashMap<>());
            path.putIfAbsent(rs.getString(3), path.size());
        });

        return new ReferenceData(
                Collections.unmodifiableMap(tripDirections),
                Collections.unmodifiableMap(tripShapes),
                Collections.unmodifiableMap(travelTimes),
                Collections.unmodifiableMap(directionHeadways),
                Collections.unmodifiableMap(routeHeadways),
                deepUnmodifiable(shapeStops),
                deepUnmodifiable(trunkPositions));
    }

    @FunctionalInterface
    private interface RowHandler {
        void accept(ResultSet rs) throws SQLException;
    }

    private void query(String what, String sql, RowHandler handler) {
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement()) {
            // Stream rows instead of buffering the whole result (trips is ~200k rows).
            conn.setAutoCommit(false);
            stmt.setFetchSize(10_000);
            try (ResultSet rs = stmt.executeQuery(sql)) {
                while (rs.next()) {
                    handler.accept(rs);
                }
            }
            conn.commit();
        } catch (SQLException e) {
            log.warn("failed to load {}: {}", what, e.getMessage());
        }
    }

    private static <K, V> Map<String, Map<K, V>> deepUnmodifiable(Map<String, Map<K, V>> nested) {
        Map<String, Map<K, V>> out = new HashMap<>(nested.size());
        nested.forEach((k, v) -> out.put(k, Collections.unmodifiableMap(v)));
        return Collections.unmodifiableMap(out);
    }

    @Override
    public void close() {
        dataSource.close();
    }

    private static String env(String key, String fallback) {
        String value = System.getenv(key);
        return value != null && !value.isEmpty() ? value : fallback;
    }
}
