package com.ttcintelligence.delaypredictor;

import ca.ttc.intelligence.VehiclePosition;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;

/** Shared fixtures: a registry-free Avro serde and small reference datasets. */
final class TestData {

    private TestData() {
    }

    /** Plain Avro binary serde, so tests don't need a Schema Registry. */
    static Serde<VehiclePosition> avroSerde() {
        SpecificDatumWriter<VehiclePosition> writer = new SpecificDatumWriter<>(VehiclePosition.class);
        SpecificDatumReader<VehiclePosition> reader = new SpecificDatumReader<>(VehiclePosition.class);
        return Serdes.serdeFrom(
                (topic, vp) -> {
                    try {
                        ByteArrayOutputStream out = new ByteArrayOutputStream();
                        BinaryEncoder enc = EncoderFactory.get().binaryEncoder(out, null);
                        writer.write(vp, enc);
                        enc.flush();
                        return out.toByteArray();
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                },
                (topic, bytes) -> {
                    try {
                        BinaryDecoder dec = DecoderFactory.get().binaryDecoder(bytes, null);
                        return reader.read(null, dec);
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                });
    }

    static VehiclePosition vehicle(String vehicleId, String routeId, String tripId, int stopSeq, long gpsSeconds) {
        return VehiclePosition.newBuilder()
                .setVehicleId(vehicleId)
                .setRouteId(routeId)
                .setLatitude(43.65)
                .setLongitude(-79.38)
                .setTimestamp(gpsSeconds)
                .setTripId(tripId)
                .setCurrentStopSequence(stopSeq)
                .build();
    }

    /**
     * Route 52, direction 0, with three stop patterns:
     * <pre>
     *   shape A (main path): T0 .. T29                 seq 1..30
     *   shape B (branch):    T0 .. T19, then B1 .. B10 seq 1..30
     *   shape C (joins late): C1 .. C5, then T10 .. T29 seq 1..25
     * </pre>
     * Trips: a1,a2,a3 run A; b1 runs B; c1 runs C. Also route 504 dir 0 with a
     * single shape S (stops S0..S19) and trips t1..t9.
     */
    static ReferenceData branchedRoute() {
        Map<String, Integer> tripDirections = new HashMap<>();
        Map<String, String> tripShapes = new HashMap<>();
        for (String t : new String[] {"a1", "a2", "a3"}) {
            tripDirections.put(t, 0);
            tripShapes.put(t, "A");
        }
        tripDirections.put("b1", 0);
        tripShapes.put("b1", "B");
        tripDirections.put("c1", 0);
        tripShapes.put("c1", "C");
        for (int i = 1; i <= 9; i++) {
            tripDirections.put("t" + i, 0);
            tripShapes.put("t" + i, "S");
        }

        Map<String, Map<Integer, String>> shapeStops = new HashMap<>();
        Map<Integer, String> a = new HashMap<>();
        Map<Integer, String> b = new HashMap<>();
        Map<Integer, String> c = new HashMap<>();
        Map<Integer, String> s = new HashMap<>();
        for (int i = 0; i < 30; i++) {
            a.put(i + 1, "T" + i);
            b.put(i + 1, i < 20 ? "T" + i : "B" + (i - 19));
        }
        for (int i = 1; i <= 5; i++) {
            c.put(i, "C" + i);
        }
        for (int i = 10; i < 30; i++) {
            c.put(i - 4, "T" + i); // seq 6 -> T10 ... seq 25 -> T29
        }
        for (int i = 0; i < 20; i++) {
            s.put(i + 1, "S" + i);
        }
        shapeStops.put("A", a);
        shapeStops.put("B", b);
        shapeStops.put("C", c);
        shapeStops.put("S", s);

        Map<String, Map<String, Integer>> trunk = new HashMap<>();
        Map<String, Integer> trunk52 = new LinkedHashMap<>();
        for (int i = 0; i < 30; i++) {
            trunk52.put("T" + i, i);
        }
        Map<String, Integer> trunk504 = new LinkedHashMap<>();
        for (int i = 0; i < 20; i++) {
            trunk504.put("S" + i, i);
        }
        trunk.put("52:0", trunk52);
        trunk.put("504:0", trunk504);

        Map<String, Double> travel = Map.of("52:0", 58.0, "504:0", 40.0);

        Map<String, Double> directionHeadways = new HashMap<>();
        Map<String, Double> routeHeadways = new HashMap<>();
        for (int h = 0; h < 24; h++) {
            directionHeadways.put("504:0:" + h, 5.0);
            // Busier direction is 1 (every 2.5 min); the old code would have
            // compared direction 0 against this.
            routeHeadways.put("504:" + h, 2.5);
            routeHeadways.put("52:" + h, 6.0);
        }

        return new ReferenceData(tripDirections, tripShapes, travel, directionHeadways, routeHeadways,
                shapeStops, trunk);
    }
}
