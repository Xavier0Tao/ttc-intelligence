package com.ttcintelligence.delaypredictor;

/**
 * Latest known position of one vehicle within a window: the trip it is running,
 * its stop sequence on that trip, and the feed timestamp it was observed at.
 * Jackson-serialized by {@link VehicleMapSerde} for the window store and its
 * changelog topic.
 *
 * <p>The count of snapshots is the per-direction vehicle count used for the
 * headway estimate. The trip id plus stop sequence let the predictor place the
 * vehicle on the route's main path for the bunching check; the stop sequence on
 * its own is not enough, because it only means something within one branch.
 * {@code tripId} can be null for records written before it was added.
 */
public class VehicleSnapshot {

    public String tripId;
    public int stopSequence;
    public long timestamp;

    public VehicleSnapshot() {
    }

    public VehicleSnapshot(String tripId, int stopSequence, long timestamp) {
        this.tripId = tripId;
        this.stopSequence = stopSequence;
        this.timestamp = timestamp;
    }
}
