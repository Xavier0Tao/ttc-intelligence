package com.ttcintelligence.delaypredictor;

/**
 * Latest known position of one vehicle within a window: its stop sequence and
 * the feed timestamp it was observed at. Jackson-serialized by
 * {@link VehicleMapSerde} for the window store and its changelog topic. The
 * stop sequence lets the predictor order vehicles along the route and measure
 * the spacing between consecutive ones (bunching); the count of snapshots is
 * the per-direction vehicle count used for the headway estimate.
 */
public class VehicleSnapshot {

    public int stopSequence;
    public long timestamp;

    public VehicleSnapshot() {
    }

    public VehicleSnapshot(int stopSequence, long timestamp) {
        this.stopSequence = stopSequence;
        this.timestamp = timestamp;
    }
}
