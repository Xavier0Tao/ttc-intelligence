package com.ttcintelligence.delaypredictor;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;
import java.util.Optional;

class VehiclePositionTimestampExtractorTest {

    private final VehiclePositionTimestampExtractor extractor = new VehiclePositionTimestampExtractor();

    private static ConsumerRecord<Object, Object> record(Object value, long produceMs) {
        return new ConsumerRecord<>("vehicle-positions", 0, 0L, produceMs, TimestampType.CREATE_TIME,
                0, 0, "k", value, new RecordHeaders(), Optional.empty());
    }

    @Test
    void usesGpsTimeConvertedFromSeconds() {
        long gpsSeconds = 1_700_000_000L;
        long produceMs = gpsSeconds * 1000 + 40_000; // fix taken 40s before we produced it
        Object vp = TestData.vehicle("v1", "504", "t1", 3, gpsSeconds);
        assertEquals(gpsSeconds * 1000, extractor.extract(record(vp, produceMs), -1));
    }

    @Test
    void staleFixKeepsItsOldTimestamp() {
        long gpsSeconds = 1_700_000_000L;
        long produceMs = gpsSeconds * 1000 + 15 * 60_000; // 15 min old position, republished
        Object vp = TestData.vehicle("v1", "504", "t1", 3, gpsSeconds);
        assertEquals(gpsSeconds * 1000, extractor.extract(record(vp, produceMs), -1));
    }

    @Test
    void fallsBackToProduceTimeWhenGpsMissing() {
        Object vp = TestData.vehicle("v1", "504", "t1", 3, 0L);
        assertEquals(123_456L, extractor.extract(record(vp, 123_456L), -1));
    }

    @Test
    void fallsBackWhenGpsClockIsFarAhead() {
        long produceMs = 1_700_000_000_000L;
        long gpsSeconds = (produceMs + 60 * 60_000) / 1000; // an hour in the future
        Object vp = TestData.vehicle("v1", "504", "t1", 3, gpsSeconds);
        assertEquals(produceMs, extractor.extract(record(vp, produceMs), -1));
    }

    @Test
    void doesNotDoubleConvertMilliseconds() {
        assertEquals(1_700_000_000_000L, VehiclePositionTimestampExtractor.toMillis(1_700_000_000_000L));
        assertEquals(1_700_000_000_000L, VehiclePositionTimestampExtractor.toMillis(1_700_000_000L));
    }
}
