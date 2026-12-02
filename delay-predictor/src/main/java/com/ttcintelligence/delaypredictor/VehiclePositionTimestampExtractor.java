package com.ttcintelligence.delaypredictor;

import ca.ttc.intelligence.VehiclePosition;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;

/**
 * Tells Kafka Streams to window vehicle positions by the time the vehicle's GPS
 * fix was taken (the GTFS-RT {@code timestamp} field), not by the time the Go
 * poller happened to produce the record to Kafka.
 *
 * <p>Why it matters: the poller republishes the whole feed every 15 seconds,
 * including vehicles whose position has not changed in minutes (out of service,
 * GPS dropout, parked at a garage but still listed). With produce time, every
 * one of those stale rows lands in the current window and the vehicle is
 * counted as "running", which makes service look better than it is. With GPS
 * time, a stale row belongs to the window when the fix was taken; once that
 * window has closed it is dropped as late, so only vehicles that actually
 * reported during the window are counted.
 *
 * <p>Two guards keep one bad record from hurting everyone else:
 * <ul>
 *   <li>Missing or zero GPS timestamp: fall back to the Kafka record timestamp.</li>
 *   <li>GPS clock far ahead of the producer: also fall back. Stream time is the
 *       highest timestamp seen on a partition, so a single fix stamped an hour in
 *       the future would close every open window early and drop all the real
 *       records as late.</li>
 * </ul>
 */
public class VehiclePositionTimestampExtractor implements TimestampExtractor {

    /** How far a GPS timestamp may run ahead of produce time before we distrust it. */
    static final long MAX_FUTURE_SKEW_MS = 60_000L;

    /**
     * GTFS-RT timestamps are POSIX seconds. Anything above this is already in
     * milliseconds (1e11 seconds is the year 5138), so we don't multiply again.
     */
    private static final long SECONDS_CUTOFF = 100_000_000_000L;

    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
        long produceTime = record.timestamp();
        if (record.value() instanceof VehiclePosition vp) {
            long gpsTime = toMillis(vp.getTimestamp());
            if (gpsTime > 0 && (produceTime <= 0 || gpsTime <= produceTime + MAX_FUTURE_SKEW_MS)) {
                return gpsTime;
            }
        }
        return produceTime >= 0 ? produceTime : partitionTime;
    }

    static long toMillis(long feedTimestamp) {
        if (feedTimestamp <= 0) {
            return 0;
        }
        return feedTimestamp < SECONDS_CUTOFF ? feedTimestamp * 1000L : feedTimestamp;
    }
}
