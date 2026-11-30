package com.ttcintelligence.delaypredictor;

import static org.junit.jupiter.api.Assertions.assertEquals;

import ca.ttc.intelligence.VehiclePosition;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Runs the real topology in-process. Every record is "produced" at the same
 * wall-clock instant, but carries a different GPS time: the windows must
 * follow the GPS time.
 */
class DelayPredictorTopologyTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final long WINDOW_MS = DelayPredictorApp.WINDOW_SIZE.toMillis();
    // A window boundary, in seconds.
    private static final long T0 = (1_700_000_000_000L / WINDOW_MS) * WINDOW_MS / 1000;

    private TopologyTestDriver driver;
    private TestInputTopic<String, VehiclePosition> input;
    private TestOutputTopic<String, String> output;
    private final AtomicReference<ReferenceData> reference = new AtomicReference<>(TestData.branchedRoute());

    @BeforeEach
    void setUp() {
        Serde<VehiclePosition> serde = TestData.avroSerde();
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "delay-predictor-test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
        driver = new TopologyTestDriver(
                DelayPredictorApp.buildTopology("in", "out", serde, reference::get), props);
        input = driver.createInputTopic("in", Serdes.String().serializer(), serde.serializer());
        output = driver.createOutputTopic("out", Serdes.String().deserializer(), Serdes.String().deserializer());
    }

    @AfterEach
    void tearDown() {
        driver.close();
    }

    private void send(VehiclePosition vp, long produceSeconds) {
        input.pipeInput(vp.getVehicleId(), vp, Instant.ofEpochSecond(produceSeconds));
    }

    @Test
    void windowsFollowGpsTimeAndDropStaleFixes() throws Exception {
        long producedAt = T0 + 330; // all three produced 5.5 min after T0, in window 2
        send(TestData.vehicle("v1", "504", "t1", 2, T0 + 10), producedAt);   // GPS: window 1
        send(TestData.vehicle("v2", "504", "t2", 10, T0 + 20), producedAt);  // GPS: window 1
        send(TestData.vehicle("v3", "504", "t3", 15, T0 + 310), producedAt); // GPS: window 2

        // Advance stream time past window 2's end + grace so both windows close.
        long closeAt = T0 + 600 + DelayPredictorApp.WINDOW_GRACE.toSeconds() + 1;
        send(TestData.vehicle("v9", "504", "t9", 1, closeAt), closeAt);

        // A stale fix from window 1 arriving now is too late and must be ignored,
        // rather than counting v4 as a running vehicle.
        send(TestData.vehicle("v4", "504", "t4", 5, T0 + 30), closeAt);

        List<JsonNode> results = output.readValuesToList().stream().map(this::parse).toList();
        assertEquals(2, results.size(), "one result per closed window: " + results);

        JsonNode w1 = results.get(0);
        assertEquals(T0 * 1000, w1.get("window_start").asLong());
        assertEquals(2, w1.get("vehicle_count").asInt());
        assertEquals(20.0, w1.get("actual_headway_minutes").asDouble()); // 40 min / 2 vehicles
        assertEquals(5.0, w1.get("scheduled_headway_minutes").asDouble()); // direction 0's own schedule
        assertEquals("direction", w1.get("scheduled_headway_source").asText());

        JsonNode w2 = results.get(1);
        assertEquals((T0 + 300) * 1000, w2.get("window_start").asLong());
        assertEquals(1, w2.get("vehicle_count").asInt());
    }

    @Test
    void referenceRefreshIsPickedUpWithoutRebuildingTheTopology() throws Exception {
        send(TestData.vehicle("v1", "504", "t1", 2, T0 + 10), T0 + 10);
        // Swap in a schedule where direction 0 has no per-direction row.
        ReferenceData old = reference.get();
        reference.set(new ReferenceData(old.tripDirections(), old.tripShapes(), old.travelTimes(),
                java.util.Map.of(), old.routeHeadways(), old.shapeStops(), old.trunkPositions()));

        long closeAt = T0 + 300 + DelayPredictorApp.WINDOW_GRACE.toSeconds() + 1;
        send(TestData.vehicle("v9", "504", "t9", 1, closeAt), closeAt);

        JsonNode w1 = parse(output.readValue());
        assertEquals(2.5, w1.get("scheduled_headway_minutes").asDouble());
        assertEquals("route_fallback", w1.get("scheduled_headway_source").asText());
    }

    private JsonNode parse(String json) {
        try {
            return MAPPER.readTree(json);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
