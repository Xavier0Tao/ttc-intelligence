package com.ttcintelligence.delaypredictor;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.Map;
import java.util.OptionalDouble;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * JDBC helper for the reference tables the delay predictor joins against,
 * backed by a small HikariCP connection pool. Connection settings come from the
 * DB_HOST, DB_PORT, DB_NAME, DB_USER and DB_PASSWORD environment variables.
 *
 * <p>Three of the lookups are loaded once at startup into memory because they
 * are static-GTFS reference data that never changes while the app runs
 * (trip->direction, travel time, stop counts); only the scheduled-headway
 * lookup runs per window.
 */
public class TimescaleDBClient implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(TimescaleDBClient.class);

    private static final String HEADWAY_QUERY =
            "SELECT scheduled_headway_minutes FROM scheduled_headways WHERE route_id = ? AND hour_of_day = ?";
    private static final String TRIP_DIRECTIONS_QUERY =
            "SELECT trip_id, direction_id FROM trips WHERE direction_id IS NOT NULL";
    private static final String TRAVEL_TIMES_QUERY =
            "SELECT route_id, direction_id, travel_minutes FROM route_travel_times";
    private static final String STOP_COUNTS_QUERY =
            "SELECT route_id, direction_id, COUNT(*) AS n FROM route_stops GROUP BY route_id, direction_id";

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

    /**
     * Returns the scheduled headway in minutes for a route at the given hour
     * of day, or empty if no schedule entry exists (or the query fails).
     */
    public OptionalDouble getScheduledHeadway(String routeId, int hourOfDay) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement stmt = conn.prepareStatement(HEADWAY_QUERY)) {
            stmt.setString(1, routeId);
            stmt.setInt(2, hourOfDay);
            try (ResultSet rs = stmt.executeQuery()) {
                if (rs.next()) {
                    return OptionalDouble.of(rs.getDouble(1));
                }
                return OptionalDouble.empty();
            }
        } catch (SQLException e) {
            log.warn("scheduled headway lookup failed for route={} hour={}: {}", routeId, hourOfDay, e.getMessage());
            return OptionalDouble.empty();
        }
    }

    /**
     * Loads the full static-GTFS trip_id -> direction_id mapping into memory.
     * The GTFS-RT feed does not populate direction_id on vehicle positions, so
     * the predictor resolves direction from the trip instead.
     */
    public Map<String, Integer> loadTripDirections() {
        Map<String, Integer> directions = new HashMap<>(200_000);
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(TRIP_DIRECTIONS_QUERY)) {
            while (rs.next()) {
                directions.put(rs.getString(1), rs.getInt(2));
            }
        } catch (SQLException e) {
            log.error("failed to load trip directions: {}", e.getMessage());
        }
        return directions;
    }

    /**
     * Loads one-way travel time (minutes) keyed by "{routeId}:{directionId}".
     * This is the time scale that turns a per-direction vehicle count into an
     * actual headway: headway = travel_time / vehicles_running_that_direction.
     */
    public Map<String, Double> loadRouteTravelTimes() {
        Map<String, Double> travelTimes = new HashMap<>();
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(TRAVEL_TIMES_QUERY)) {
            while (rs.next()) {
                travelTimes.put(rs.getString(1) + ":" + rs.getInt(2), rs.getDouble(3));
            }
        } catch (SQLException e) {
            log.error("failed to load route travel times: {}", e.getMessage());
        }
        return travelTimes;
    }

    /**
     * Loads the number of stops per route+direction, keyed by
     * "{routeId}:{directionId}". Used to convert a gap measured in stops into a
     * gap in minutes (minutes_per_stop = travel_time / stop_count) for the
     * bunching signal.
     */
    public Map<String, Integer> loadRouteStopCounts() {
        Map<String, Integer> counts = new HashMap<>();
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(STOP_COUNTS_QUERY)) {
            while (rs.next()) {
                counts.put(rs.getString(1) + ":" + rs.getInt(2), rs.getInt(3));
            }
        } catch (SQLException e) {
            log.error("failed to load route stop counts: {}", e.getMessage());
        }
        return counts;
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
