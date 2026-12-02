package com.ttcintelligence.delaypredictor;

import java.util.Map;
import java.util.OptionalDouble;

/**
 * One immutable snapshot of the static-GTFS reference data the predictor joins
 * against. Everything here comes from TimescaleDB, is loaded in one go, and is
 * never mutated afterwards: a refresh builds a whole new snapshot and swaps it
 * in atomically (see {@link DelayPredictorApp}), so a window that is being
 * scored always sees one consistent version of the schedule.
 *
 * <p>Keys are plain strings: {@code "route:direction"} and
 * {@code "route:direction:hour"}, where route is the public route number
 * ("504") that the live feed uses.
 *
 * @param tripDirections   trip_id -> direction_id (the live feed doesn't populate direction)
 * @param tripShapes       trip_id -> shape_id, i.e. which branch/variant a trip runs
 * @param travelTimes      "route:dir" -> median one-way trip minutes
 * @param directionHeadways "route:dir:hour" -> scheduled headway minutes for that direction
 * @param routeHeadways    "route:hour" -> scheduled headway of the busier direction
 *                         (legacy table; only a fallback when the per-direction row is missing)
 * @param shapeStops       shape_id -> (stop_sequence -> stop_id) for that shape's stop pattern
 * @param trunkPositions   "route:dir" -> (stop_id -> 0-based position along the route's
 *                         main path, the most frequent shape)
 */
public record ReferenceData(
        Map<String, Integer> tripDirections,
        Map<String, String> tripShapes,
        Map<String, Double> travelTimes,
        Map<String, Double> directionHeadways,
        Map<String, Double> routeHeadways,
        Map<String, Map<Integer, String>> shapeStops,
        Map<String, Map<String, Integer>> trunkPositions) {

    public static ReferenceData empty() {
        return new ReferenceData(Map.of(), Map.of(), Map.of(), Map.of(), Map.of(), Map.of(), Map.of());
    }

    /** Where a scheduled headway came from; emitted so the output is honest about it. */
    public enum HeadwaySource { DIRECTION, ROUTE_FALLBACK }

    public record ScheduledHeadway(double minutes, HeadwaySource source) {
    }

    /**
     * Scheduled headway for one direction of a route in a given hour. Prefers
     * the per-direction value; falls back to the legacy busier-direction value
     * so the service keeps working before the GTFS loader has been re-run.
     */
    public ScheduledHeadway scheduledHeadway(String routeId, int directionId, int hourOfDay) {
        Double perDirection = directionHeadways.get(routeId + ":" + directionId + ":" + hourOfDay);
        if (perDirection != null) {
            return new ScheduledHeadway(perDirection, HeadwaySource.DIRECTION);
        }
        Double perRoute = routeHeadways.get(routeId + ":" + hourOfDay);
        if (perRoute != null) {
            return new ScheduledHeadway(perRoute, HeadwaySource.ROUTE_FALLBACK);
        }
        return null;
    }

    public OptionalDouble travelMinutes(String routeId, int directionId) {
        Double minutes = travelTimes.get(routeId + ":" + directionId);
        return minutes == null || minutes <= 0 ? OptionalDouble.empty() : OptionalDouble.of(minutes);
    }

    /** Direction from the static trips table, or null if the trip is unknown. */
    public Integer directionOfTrip(String tripId) {
        return tripId == null ? null : tripDirections.get(tripId);
    }

    /** Number of stops on the route's main path for one direction (0 if unknown). */
    public int trunkStopCount(String routeId, int directionId) {
        Map<String, Integer> positions = trunkPositions.get(routeId + ":" + directionId);
        return positions == null ? 0 : positions.size();
    }

    /**
     * Places a vehicle on the route's main path, so vehicles on different
     * branches can be compared on one shared ruler.
     *
     * <p>A raw {@code current_stop_sequence} only means something within one
     * trip pattern: stop 20 on the 52A is not the same place as stop 20 on the
     * 52B. So we translate (trip's shape, stop_sequence) to a real stop_id, and
     * then look that stop up on the main path. Returns null when the vehicle is
     * on a stretch the main path doesn't cover (a branch tail), or when the trip
     * or shape is unknown; such vehicles still count towards headway, they just
     * can't be placed for the spacing check.
     */
    public Integer trunkPosition(String routeId, int directionId, String tripId, int stopSequence) {
        if (tripId == null) {
            return null;
        }
        String shapeId = tripShapes.get(tripId);
        if (shapeId == null) {
            return null;
        }
        Map<Integer, String> stops = shapeStops.get(shapeId);
        if (stops == null) {
            return null;
        }
        String stopId = stops.get(stopSequence);
        if (stopId == null) {
            return null;
        }
        Map<String, Integer> positions = trunkPositions.get(routeId + ":" + directionId);
        return positions == null ? null : positions.get(stopId);
    }

    /**
     * True when the snapshot has the minimum needed to score anything. Used to
     * refuse swapping in a refresh that came back empty (DB down, tables being
     * reloaded) instead of wiping out a good snapshot.
     */
    public boolean isUsable() {
        return !tripDirections.isEmpty() && !travelTimes.isEmpty()
                && !(directionHeadways.isEmpty() && routeHeadways.isEmpty());
    }

    public String summary() {
        return String.format("%d trip->direction, %d trip->shape, %d travel-time, %d direction-headway, "
                        + "%d route-headway, %d shape patterns, %d main paths",
                tripDirections.size(), tripShapes.size(), travelTimes.size(), directionHeadways.size(),
                routeHeadways.size(), shapeStops.size(), trunkPositions.size());
    }
}
