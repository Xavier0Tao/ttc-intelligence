// Pure state logic for the live feed, kept separate from useLiveFeed so it can
// be unit-tested without a WebSocket, timers or React.

// Client-side prune of vehicles this page hasn't heard from in a while (the
// server's Redis TTL handles the snapshot; this handles a long-lived page).
// Staleness is measured from the client's own receipt time (_seenAtMs),
// NOT the feed's embedded vehicle.timestamp: that's the vehicle's last GPS
// fix, which routinely lags real time by minutes even for actively-tracked
// vehicles, and comparing it against wall-clock time evicted almost
// everything within one flush cycle.
export const STALE_VEHICLE_MS = 180_000;

// Delays are computed per route AND direction, so a route has up to two rows;
// key them by both so the two directions don't overwrite each other.
export const delayKey = (d) => `${d.route_id}:${d.direction_id}`;

export function emptyPending() {
  return {
    vehicles: new Map(),
    crowding: new Map(),
    delays: new Map(),
    alerts: new Map(),
    ripples: new Map(),
  };
}

/**
 * Records one incremental WS message into the pending batch. Later messages
 * for the same key overwrite earlier ones (last write wins within a flush).
 * Messages missing their key are dropped. Returns false for types this
 * function doesn't buffer (e.g. 'snapshot', which the caller applies directly).
 */
export function applyMessage(pending, msg) {
  const d = msg?.data;
  switch (msg?.type) {
    case 'vehicle_update':
      if (d?.vehicle_id) pending.vehicles.set(d.vehicle_id, d);
      return true;
    case 'crowding_update':
      if (d?.vehicle_id) pending.crowding.set(d.vehicle_id, d);
      return true;
    case 'delay_update':
      if (d?.route_id != null && d?.direction_id != null) pending.delays.set(delayKey(d), d);
      return true;
    case 'alert_update':
      if (d?.alert_id) pending.alerts.set(d.alert_id, d);
      return true;
    case 'ripple_update':
      if (d?.ripple_id) pending.ripples.set(d.ripple_id, d);
      return true;
    default:
      return false;
  }
}

/**
 * Folds a flushed batch into the current vehicle map: merges position
 * updates (stamping client receipt time), attaches crowding to vehicles we
 * already know about, and prunes vehicles not heard from in STALE_VEHICLE_MS.
 * Returns a new Map; `prev` is not mutated.
 */
export function mergeVehicles(prev, batch, now) {
  const next = new Map(prev);
  batch.vehicles.forEach((v, id) => next.set(id, { ...next.get(id), ...v, _seenAtMs: now }));
  // Crowding for a vehicle we haven't seen yet is dropped: there is no
  // position to draw it at, and the next crowding update will carry it.
  batch.crowding.forEach((c, id) => {
    const cur = next.get(id);
    if (cur) next.set(id, { ...cur, crowding_level: c.crowding_level });
  });
  const cutoff = now - STALE_VEHICLE_MS;
  next.forEach((v, id) => {
    if (v._seenAtMs && v._seenAtMs < cutoff) next.delete(id);
  });
  return next;
}

/** Last-write-wins merge for keyed maps (delays, alerts, ripples). */
export function mergeMap(prev, updates) {
  const next = new Map(prev);
  updates.forEach((v, id) => next.set(id, v));
  return next;
}
