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
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalDouble;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Kafka Streams application that estimates the actual headway per route and
 * direction over 5-minute tumbling windows, compares it against the scheduled
 * headway, and publishes a JSON delay score (plus a bunching flag) per
 * route+direction per window to the delay-predictions topic.
 *
 * <p>Actual headway is estimated as {@code travel_time / vehicles_running},
 * where travel_time is the route's median one-way trip duration (loaded from
 * TimescaleDB) and vehicles_running is the number of distinct vehicles seen on
 * that route+direction in the window. Intuitively: if a 40-minute route is run
 * by 8 vehicles one direction, they are ~5 minutes apart; if service thins to 4
 * vehicles the gap doubles to ~10 minutes, which is a real, detectable delay.
 *
 * <p>Headway is computed per direction (the two directions have independent
 * vehicle spacing), so the output is keyed by {@code "{routeId}:{directionId}"}.
 * Direction is resolved from the static-GTFS trips table because the TTC
 * GTFS-RT feed does not populate it.
 */
public class DelayPredictorApp {

    private static final Logger log = LoggerFactory.getLogger(DelayPredictorApp.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final Duration WINDOW_SIZE = Duration.ofMinutes(5);
    private static final Duration WINDOW_GRACE = Duration.ofSeconds(30);
    private static final ZoneId TORONTO = ZoneId.of("America/Toronto");

    // A route is "bunched" when its closest pair of consecutive vehicles is
    // under a third of the average spacing: buses nose-to-tail while a long gap
    // opens elsewhere. Needs >= 3 vehicles for an "average" to mean anything.
    private static final double BUNCHING_RATIO = 0.33;
    private static final int MIN_VEHICLES_FOR_BUNCHING = 3;

    public static void main(String[] args) {
        Properties config = AppConfig.load();
        String bootstrapServers = config.getProperty("kafka.bootstrap.servers");
        String schemaRegistryUrl = config.getProperty("kafka.schema.registry.url");
        String applicationId = config.getProperty("kafka.application.id");
        String inputTopic = config.getProperty("kafka.input.topic");
        String outputTopic = config.getProperty("kafka.output.topic");

        TimescaleDBClient db = new TimescaleDBClient();

        // The TTC GTFS-RT feed does not populate trip.direction_id, so we
        // resolve direction from the static GTFS trips table instead.
        Map<String, Integer> tripDirections = db.loadTripDirections();
        Map<String, Double> travelTimes = db.loadRouteTravelTimes();
        Map<String, Integer> stopCounts = db.loadRouteStopCounts();
        if (tripDirections.isEmpty() || travelTimes.isEmpty()) {
            log.warn("trips/travel-time reference data is empty — most windows will be "
                    + "skipped. Run `make load-gtfs` to populate it.");
        } else {
            log.info("loaded {} trip->direction, {} travel-time, {} stop-count reference entries",
                    tripDirections.size(), travelTimes.size(), stopCounts.size());
        }

        Properties streamsProps = new Properties();
        streamsProps.put(StreamsConfig.APPLICATION_ID_CONFIG, applicationId);
        streamsProps.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        // The topic may contain non-Avro records (e.g. from earlier JSON
        // producers); skip them instead of crashing the application.
        streamsProps.put(StreamsConfig.DEFAULT_DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG,
                LogAndContinueExceptionHandler.class);

        KafkaStreams streams = new KafkaStreams(
                buildTopology(inputTopic, outputTopic, schemaRegistryUrl, db,
                        tripDirections, travelTimes, stopCounts),
                streamsProps);

        CountDownLatch latch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close(Duration.ofSeconds(10));
            db.close();
            latch.countDown();
        }));

        log.info("starting delay-predictor: {} -> {} (bootstrap={}, schema-registry={})",
                inputTopic, outputTopic, bootstrapServers, schemaRegistryUrl);
        streams.start();
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    static Topology buildTopology(
            String inputTopic, String outputTopic, String schemaRegistryUrl, TimescaleDBClient db,
            Map<String, Integer> tripDirections, Map<String, Double> travelTimes,
            Map<String, Integer> stopCounts) {

        Serde<VehiclePosition> vehicleSerde = vehiclePositionSerde(schemaRegistryUrl);
        StreamsBuilder builder = new StreamsBuilder();

        builder.stream(inputTopic, Consumed.with(Serdes.String(), vehicleSerde))
                .filter((key, vp) -> vp != null
                        && vp.getRouteId() != null && !vp.getRouteId().isEmpty()
                        && vp.getVehicleId() != null && !vp.getVehicleId().isEmpty()
                        && vp.getCurrentStopSequence() != null
                        && resolveDirection(vp, tripDirections) != null)
                .groupBy((key, vp) -> vp.getRouteId() + ":" + resolveDirection(vp, tripDirections),
                        Grouped.with(Serdes.String(), vehicleSerde))
                .windowedBy(TimeWindows.ofSizeAndGrace(WINDOW_SIZE, WINDOW_GRACE))
                .aggregate(
                        HashMap::new,
                        (routeDirection, vp, vehicles) -> {
                            VehicleSnapshot previous = vehicles.get(vp.getVehicleId());
                            if (previous == null || vp.getTimestamp() >= previous.timestamp) {
                                vehicles.put(vp.getVehicleId(),
                                        new VehicleSnapshot(vp.getCurrentStopSequence(), vp.getTimestamp()));
                            }
                            return vehicles;
                        },
                        Materialized.with(Serdes.String(), new VehicleMapSerde()))
                .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()))
                .toStream()
                .map((windowedKey, vehicles) -> KeyValue.pair(
                        windowedKey.key(),
                        toPrediction(windowedKey, vehicles, db, travelTimes, stopCounts)))
                .filter((key, prediction) -> prediction != null)
                .to(outputTopic, Produced.with(Serdes.String(), Serdes.String()));

        return builder.build();
    }

    /**
     * Resolves the direction of travel: from the event when present, otherwise
     * from the static-GTFS trip lookup. Null when neither source knows.
     */
    private static Integer resolveDirection(VehiclePosition vp, Map<String, Integer> tripDirections) {
        if (vp.getDirectionId() != null) {
            return vp.getDirectionId();
        }
        if (vp.getTripId() != null) {
            return tripDirections.get(vp.getTripId());
        }
        return null;
    }

    /**
     * Builds the delay prediction JSON for one closed window of one
     * route+direction, or null when there is no schedule or travel-time entry
     * to compare against (nothing meaningful to say).
     */
    private static String toPrediction(Windowed<String> windowedKey, Map<String, VehicleSnapshot> vehicles,
                                       TimescaleDBClient db, Map<String, Double> travelTimes,
                                       Map<String, Integer> stopCounts) {
        String key = windowedKey.key();
        int split = key.lastIndexOf(':');
        String routeId = key.substring(0, split);
        int directionId = Integer.parseInt(key.substring(split + 1));
        long windowStart = windowedKey.window().start();
        long windowEnd = windowedKey.window().end();

        int hourOfDay = ZonedDateTime.ofInstant(Instant.ofEpochMilli(windowStart), TORONTO).getHour();
        OptionalDouble scheduled = db.getScheduledHeadway(routeId, hourOfDay);
        if (scheduled.isEmpty()) {
            log.debug("no scheduled headway for route={} hour={}; skipping window", routeId, hourOfDay);
            return null;
        }
        Double travelMinutes = travelTimes.get(key);
        if (travelMinutes == null || travelMinutes <= 0) {
            log.debug("no travel time for {}; skipping window", key);
            return null;
        }

        int vehicleCount = vehicles.size();
        if (vehicleCount < 1) {
            return null;
        }

        // Actual headway: time for one vehicle to run the route, divided across
        // however many vehicles are currently running it. Fewer vehicles than
        // scheduled -> larger gaps -> positive delay score.
        double actualHeadway = travelMinutes / vehicleCount;
        double scheduledHeadway = scheduled.getAsDouble();
        double delayScore = actualHeadway - scheduledHeadway;

        BunchingResult bunch = detectBunching(vehicles, travelMinutes, stopCounts.get(key));

        ObjectNode json = MAPPER.createObjectNode();
        json.put("route_id", routeId);
        json.put("direction_id", directionId);
        json.put("window_start", windowStart);
        json.put("window_end", windowEnd);
        json.put("vehicle_count", vehicleCount);
        json.put("actual_headway_minutes", round2(actualHeadway));
        json.put("scheduled_headway_minutes", round2(scheduledHeadway));
        json.put("delay_score", round2(delayScore));
        if (bunch.minGapMinutes != null) {
            json.put("min_gap_minutes", round2(bunch.minGapMinutes));
        } else {
            json.putNull("min_gap_minutes");
        }
        json.put("bunching", bunch.bunching);
        json.put("computed_at", System.currentTimeMillis());

        log.info("route={} dir={} window=[{}..{}] vehicles={} actual={}m scheduled={}m "
                        + "delay_score={} bunching={}",
                routeId, directionId, windowStart, windowEnd, vehicleCount,
                round2(actualHeadway), round2(scheduledHeadway), round2(delayScore), bunch.bunching);
        return json.toString();
    }

    /**
     * Looks at how evenly the vehicles are spaced along the route (by stop
     * sequence). A route can have a normal average headway yet still run
     * bunched: several vehicles clumped together, then a long gap. We flag that
     * when the closest consecutive pair is far tighter than the average spacing.
     * The minutes figure is scaled from stops using the route's travel time.
     */
    private static BunchingResult detectBunching(Map<String, VehicleSnapshot> vehicles,
                                                 double travelMinutes, Integer stopCount) {
        int n = vehicles.size();
        if (n < 2) {
            return new BunchingResult(null, false);
        }

        List<Integer> sequences = new ArrayList<>(n);
        for (VehicleSnapshot vs : vehicles.values()) {
            sequences.add(vs.stopSequence);
        }
        Collections.sort(sequences);

        int minGapStops = Integer.MAX_VALUE;
        for (int i = 1; i < sequences.size(); i++) {
            minGapStops = Math.min(minGapStops, sequences.get(i) - sequences.get(i - 1));
        }
        int span = sequences.get(sequences.size() - 1) - sequences.get(0);

        Double minGapMinutes = null;
        if (stopCount != null && stopCount > 0) {
            double minutesPerStop = travelMinutes / stopCount;
            minGapMinutes = minGapStops * minutesPerStop;
        }

        boolean bunching = false;
        if (n >= MIN_VEHICLES_FOR_BUNCHING && span > 0) {
            double averageGapStops = (double) span / (sequences.size() - 1);
            bunching = minGapStops < BUNCHING_RATIO * averageGapStops;
        }
        return new BunchingResult(minGapMinutes, bunching);
    }

    private record BunchingResult(Double minGapMinutes, boolean bunching) {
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
