package com.ttcintelligence.delaypredictor;

import ca.ttc.intelligence.VehiclePosition;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalDouble;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.Suppressed;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.WindowStore;
import org.apache.kafka.common.utils.Bytes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Kafka Streams application that estimates the actual headway per route and
 * direction over 5-minute tumbling windows, compares it against the scheduled
 * headway for that same direction, and publishes a JSON delay score (plus a
 * bunching flag) per route+direction per window to the delay-predictions topic.
 *
 * <p>Actual headway is estimated as {@code travel_time / vehicles_running},
 * where travel_time is the route's median one-way trip duration and
 * vehicles_running is the number of distinct vehicles that reported a GPS fix
 * on that route+direction during the window. If a 40-minute route is run by 8
 * vehicles one way, they are ~5 minutes apart; if service thins to 4 the gap
 * doubles to ~10 minutes, which is a real, detectable delay.
 *
 * <p>Windows are in <b>event time</b>: the vehicle's GPS timestamp, via
 * {@link VehiclePositionTimestampExtractor}, not the time the record reached
 * Kafka.
 *
 * <p>All static-GTFS reference data (directions, travel times, schedules, stop
 * patterns) lives in an in-memory {@link ReferenceData} snapshot behind an
 * {@link AtomicReference}. It is loaded at startup and refreshed in the
 * background; the stream thread never waits on the database.
 */
public class DelayPredictorApp {

    private static final Logger log = LoggerFactory.getLogger(DelayPredictorApp.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    static final Duration WINDOW_SIZE = Duration.ofMinutes(5);
    // GPS fixes reach us up to ~45s after they were taken (vehicles report every
    // ~20-30s, we poll every 15s), so records arrive out of order by roughly that
    // much. 60s of grace keeps those; anything later is genuinely stale.
    static final Duration WINDOW_GRACE = Duration.ofSeconds(60);
    private static final ZoneId TORONTO = ZoneId.of("America/Toronto");

    public static void main(String[] args) {
        Properties config = AppConfig.load();
        String bootstrapServers = config.getProperty("kafka.bootstrap.servers");
        String schemaRegistryUrl = config.getProperty("kafka.schema.registry.url");
        String applicationId = config.getProperty("kafka.application.id");
        String inputTopic = config.getProperty("kafka.input.topic");
        String outputTopic = config.getProperty("kafka.output.topic");
        long refreshMinutes = Long.parseLong(config.getProperty("reference.refresh.minutes", "360"));

        TimescaleDBClient db = new TimescaleDBClient();
        AtomicReference<ReferenceData> reference = new AtomicReference<>(db.loadReferenceData());
        ReferenceData initial = reference.get();
        if (!initial.isUsable()) {
            log.warn("reference data is incomplete ({}) — most windows will be skipped. "
                    + "Run `make load-gtfs` to populate it.", initial.summary());
        } else {
            log.info("loaded reference data: {}", initial.summary());
        }
        if (initial.directionHeadways().isEmpty()) {
            log.warn("no per-direction scheduled headways found; falling back to the busier-direction "
                    + "value per route. Re-run `make load-gtfs` to get per-direction schedules.");
        }

        // Re-read the reference tables on a timer so a re-run of the GTFS loader
        // is picked up without a restart. The new snapshot is built off the
        // stream thread and swapped in with one atomic write; a refresh that
        // comes back empty (DB down mid-reload) is discarded, not swapped in.
        ScheduledExecutorService refresher = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "reference-refresh");
            t.setDaemon(true);
            return t;
        });
        refresher.scheduleWithFixedDelay(() -> refreshReference(db, reference),
                refreshMinutes, refreshMinutes, TimeUnit.MINUTES);

        Properties streamsProps = new Properties();
        streamsProps.put(StreamsConfig.APPLICATION_ID_CONFIG, applicationId);
        streamsProps.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        // The topic may contain non-Avro records (e.g. from earlier JSON
        // producers); skip them instead of crashing the application.
        streamsProps.put(StreamsConfig.DEFAULT_DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG,
                LogAndContinueExceptionHandler.class);

        KafkaStreams streams = new KafkaStreams(
                buildTopology(inputTopic, outputTopic, vehiclePositionSerde(schemaRegistryUrl), reference::get),
                streamsProps);

        CountDownLatch latch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            refresher.shutdownNow();
            streams.close(Duration.ofSeconds(10));
            db.close();
            latch.countDown();
        }));

        log.info("starting delay-predictor: {} -> {} (bootstrap={}, schema-registry={}, refresh every {}m)",
                inputTopic, outputTopic, bootstrapServers, schemaRegistryUrl, refreshMinutes);
        streams.start();
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    static void refreshReference(TimescaleDBClient db, AtomicReference<ReferenceData> reference) {
        try {
            ReferenceData fresh = db.loadReferenceData();
            if (fresh.isUsable()) {
                reference.set(fresh);
                log.info("refreshed reference data: {}", fresh.summary());
            } else {
                log.warn("reference refresh came back incomplete ({}); keeping the previous snapshot",
                        fresh.summary());
            }
        } catch (RuntimeException e) {
            // An exception escaping a scheduled task silently cancels all future runs.
            log.warn("reference refresh failed; keeping the previous snapshot", e);
        }
    }

    /**
     * @param reference supplies the current reference snapshot; read once per
     *                  record or window so a refresh takes effect immediately
     */
    static Topology buildTopology(String inputTopic, String outputTopic, Serde<VehiclePosition> vehicleSerde,
                                  Supplier<ReferenceData> reference) {
        StreamsBuilder builder = new StreamsBuilder();

        builder.stream(inputTopic, Consumed.with(Serdes.String(), vehicleSerde)
                        .withTimestampExtractor(new VehiclePositionTimestampExtractor()))
                .filter((key, vp) -> vp != null
                        && vp.getRouteId() != null && !vp.getRouteId().isEmpty()
                        && vp.getVehicleId() != null && !vp.getVehicleId().isEmpty()
                        && vp.getCurrentStopSequence() != null)
                // Resolve direction once per record and carry it in the key, so a
                // reference refresh can't change the answer between two lookups.
                .selectKey((key, vp) -> {
                    Integer direction = resolveDirection(vp, reference.get());
                    return direction == null ? null : vp.getRouteId() + ":" + direction;
                })
                .filter((routeDirection, vp) -> routeDirection != null)
                // Internal topics and stores are named explicitly. Auto-generated
                // names embed operator positions, so any future edit to the
                // topology would otherwise silently rename them and orphan state.
                .groupByKey(Grouped.with("vehicles-by-route-direction", Serdes.String(), vehicleSerde))
                .windowedBy(TimeWindows.ofSizeAndGrace(WINDOW_SIZE, WINDOW_GRACE))
                .aggregate(
                        HashMap::new,
                        (routeDirection, vp, vehicles) -> {
                            VehicleSnapshot previous = vehicles.get(vp.getVehicleId());
                            if (previous == null || vp.getTimestamp() >= previous.timestamp) {
                                vehicles.put(vp.getVehicleId(), new VehicleSnapshot(
                                        vp.getTripId(), vp.getCurrentStopSequence(), vp.getTimestamp()));
                            }
                            return vehicles;
                        },
                        Materialized.<String, Map<String, VehicleSnapshot>, WindowStore<Bytes, byte[]>>as(
                                        "vehicles-per-window")
                                .withKeySerde(Serdes.String())
                                .withValueSerde(new VehicleMapSerde()))
                .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded())
                        .withName("until-window-closes"))
                .toStream()
                .map((windowedKey, vehicles) -> KeyValue.pair(
                        windowedKey.key(), toPrediction(windowedKey, vehicles, reference.get())))
                .filter((key, prediction) -> prediction != null)
                .to(outputTopic, Produced.with(Serdes.String(), Serdes.String()));

        return builder.build();
    }

    /**
     * Resolves the direction of travel: from the event when present, otherwise
     * from the static-GTFS trip lookup. Null when neither source knows.
     */
    private static Integer resolveDirection(VehiclePosition vp, ReferenceData reference) {
        if (vp.getDirectionId() != null) {
            return vp.getDirectionId();
        }
        return reference.directionOfTrip(vp.getTripId());
    }

    /**
     * Builds the delay prediction JSON for one closed window of one
     * route+direction, or null when there is no schedule or travel-time entry
     * to compare against (nothing meaningful to say).
     */
    static String toPrediction(Windowed<String> windowedKey, Map<String, VehicleSnapshot> vehicles,
                               ReferenceData reference) {
        String key = windowedKey.key();
        int split = key.lastIndexOf(':');
        String routeId = key.substring(0, split);
        int directionId = Integer.parseInt(key.substring(split + 1));
        long windowStart = windowedKey.window().start();
        long windowEnd = windowedKey.window().end();

        // windowStart is GPS time now, so this is the hour the buses were
        // actually on the road, not the hour the records were processed.
        int hourOfDay = ZonedDateTime.ofInstant(Instant.ofEpochMilli(windowStart), TORONTO).getHour();
        ReferenceData.ScheduledHeadway scheduled = reference.scheduledHeadway(routeId, directionId, hourOfDay);
        if (scheduled == null) {
            log.debug("no scheduled headway for {} hour={}; skipping window", key, hourOfDay);
            return null;
        }
        OptionalDouble travel = reference.travelMinutes(routeId, directionId);
        if (travel.isEmpty()) {
            log.debug("no travel time for {}; skipping window", key);
            return null;
        }
        double travelMinutes = travel.getAsDouble();

        int vehicleCount = vehicles.size();
        if (vehicleCount < 1) {
            return null;
        }

        // Actual headway: time for one vehicle to run the route, divided across
        // however many vehicles are currently running it. Fewer vehicles than
        // scheduled -> larger gaps -> positive delay score.
        double actualHeadway = travelMinutes / vehicleCount;
        double scheduledHeadway = scheduled.minutes();
        double delayScore = actualHeadway - scheduledHeadway;

        List<Integer> positions = new ArrayList<>(vehicleCount);
        for (VehicleSnapshot vs : vehicles.values()) {
            Integer pos = reference.trunkPosition(routeId, directionId, vs.tripId, vs.stopSequence);
            if (pos != null) {
                positions.add(pos);
            }
        }
        BunchingDetector.Result bunch = BunchingDetector.detect(
                positions, travelMinutes, reference.trunkStopCount(routeId, directionId));

        ObjectNode json = MAPPER.createObjectNode();
        json.put("route_id", routeId);
        json.put("direction_id", directionId);
        json.put("window_start", windowStart);
        json.put("window_end", windowEnd);
        json.put("vehicle_count", vehicleCount);
        json.put("actual_headway_minutes", round2(actualHeadway));
        json.put("scheduled_headway_minutes", round2(scheduledHeadway));
        json.put("scheduled_headway_source",
                scheduled.source() == ReferenceData.HeadwaySource.DIRECTION ? "direction" : "route_fallback");
        json.put("delay_score", round2(delayScore));
        if (bunch.minGapMinutes() != null) {
            json.put("min_gap_minutes", round2(bunch.minGapMinutes()));
        } else {
            json.putNull("min_gap_minutes");
        }
        json.put("bunching", bunch.bunching());
        json.put("bunching_vehicle_count", bunch.placedVehicles());
        json.put("computed_at", System.currentTimeMillis());

        log.info("route={} dir={} window=[{}..{}] vehicles={} actual={}m scheduled={}m ({}) "
                        + "delay_score={} bunching={} (placed {}/{})",
                routeId, directionId, windowStart, windowEnd, vehicleCount, round2(actualHeadway),
                round2(scheduledHeadway), scheduled.source(), round2(delayScore), bunch.bunching(),
                bunch.placedVehicles(), vehicleCount);
        return json.toString();
    }

    @SuppressWarnings("unchecked")
    private static Serde<VehiclePosition> vehiclePositionSerde(String schemaRegistryUrl) {
        Map<String, Object> serdeConfig = Map.of(
                "schema.registry.url", schemaRegistryUrl,
                "specific.avro.reader", true);

        KafkaAvroSerializer serializer = new KafkaAvroSerializer();
        serializer.configure(serdeConfig, false);
        KafkaAvroDeserializer deserializer = new KafkaAvroDeserializer();
        deserializer.configure(serdeConfig, false);

        return (Serde<VehiclePosition>) (Serde<?>) Serdes.serdeFrom(serializer, deserializer);
    }

    private static double round2(double value) {
        return Math.round(value * 100.0) / 100.0;
    }
}
