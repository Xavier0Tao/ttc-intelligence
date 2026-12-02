package com.ttcintelligence.delaypredictor;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Decides whether one direction of a route is running bunched: several
 * vehicles clumped nose-to-tail while a long gap opens up elsewhere. A route
 * can have a perfectly normal average headway and still be bunched, which is
 * the thing riders actually notice.
 *
 * <p>Input is each vehicle's position along the route's main path (see
 * {@link ReferenceData#trunkPosition}), not its raw stop_sequence, so vehicles
 * on different branches are measured on the same ruler.
 */
public final class BunchingDetector {

    /** Bunched when the tightest gap is under a third of the average gap. */
    static final double BUNCHING_RATIO = 0.33;
    /** With two vehicles there is only one gap, so "tighter than average" is meaningless. */
    static final int MIN_VEHICLES_FOR_BUNCHING = 3;

    private BunchingDetector() {
    }

    /**
     * @param minGapMinutes   tightest gap converted to minutes, or null if it can't be scaled
     * @param bunching        whether the spacing is uneven enough to flag
     * @param placedVehicles  how many vehicles could be placed on the main path
     */
    public record Result(Double minGapMinutes, boolean bunching, int placedVehicles) {
    }

    /**
     * @param trunkPositions  0-based main-path positions of the vehicles that could be placed
     * @param travelMinutes   median one-way trip time, to turn stops into minutes
     * @param trunkStopCount  number of stops on the main path
     */
    public static Result detect(List<Integer> trunkPositions, double travelMinutes, int trunkStopCount) {
        int n = trunkPositions.size();
        if (n < 2) {
            return new Result(null, false, n);
        }

        List<Integer> sorted = new ArrayList<>(trunkPositions);
        Collections.sort(sorted);

        int minGapStops = Integer.MAX_VALUE;
        for (int i = 1; i < n; i++) {
            minGapStops = Math.min(minGapStops, sorted.get(i) - sorted.get(i - 1));
        }
        int span = sorted.get(n - 1) - sorted.get(0);

        Double minGapMinutes = null;
        if (trunkStopCount > 1) {
            // n stops have n-1 stop-to-stop hops end to end.
            double minutesPerHop = travelMinutes / (trunkStopCount - 1);
            minGapMinutes = minGapStops * minutesPerHop;
        }

        boolean bunching = false;
        if (n >= MIN_VEHICLES_FOR_BUNCHING && span > 0) {
            double averageGapStops = (double) span / (n - 1);
            bunching = minGapStops < BUNCHING_RATIO * averageGapStops;
        }
        return new Result(minGapMinutes, bunching, n);
    }
}
