import { describe, expect, it } from 'vitest';
import { applyMessage, emptyPending, mergeVehicles, STALE_VEHICLE_MS } from './feedState';

describe('applyMessage', () => {
  it('keeps both directions of a route as separate delay rows', () => {
    // Regression: delays used to be keyed by route_id alone, so direction 1
    // silently overwrote direction 0.
    const p = emptyPending();
    applyMessage(p, { type: 'delay_update', data: { route_id: '504', direction_id: 0, delay_score: 1.2 } });
    applyMessage(p, { type: 'delay_update', data: { route_id: '504', direction_id: 1, delay_score: -0.4 } });
    expect([...p.delays.keys()]).toEqual(['504:0', '504:1']);
  });

  it('treats direction_id 0 as present (not falsy) and drops messages missing their key', () => {
    const p = emptyPending();
    applyMessage(p, { type: 'delay_update', data: { route_id: '29', direction_id: 0 } });
    applyMessage(p, { type: 'delay_update', data: { route_id: '29' } });
    applyMessage(p, { type: 'vehicle_update', data: { lat: 43.6 } });
    applyMessage(p, { type: 'alert_update' });
    expect(p.delays.size).toBe(1);
    expect(p.vehicles.size).toBe(0);
    expect(p.alerts.size).toBe(0);
  });

  it('keeps only the latest update per vehicle within one batch', () => {
    const p = emptyPending();
    applyMessage(p, { type: 'vehicle_update', data: { vehicle_id: 'v1', lat: 1 } });
    applyMessage(p, { type: 'vehicle_update', data: { vehicle_id: 'v1', lat: 2 } });
    expect(p.vehicles.get('v1').lat).toBe(2);
  });

  it('does not buffer snapshots or unknown types', () => {
    const p = emptyPending();
    expect(applyMessage(p, { type: 'snapshot', vehicles: [] })).toBe(false);
    expect(applyMessage(p, { type: 'something_new', data: { vehicle_id: 'v1' } })).toBe(false);
  });
});

describe('mergeVehicles', () => {
  const NOW = 1_700_000_000_000;

  it('prunes by client receipt time, not the feed GPS timestamp', () => {
    // Regression: pruning by the feed's timestamp (often minutes old) evicted
    // nearly every live vehicle within one flush.
    const batch = emptyPending();
    const tenMinutesAgoSec = (NOW - 10 * 60_000) / 1000;
    batch.vehicles.set('fresh', { vehicle_id: 'fresh', timestamp: tenMinutesAgoSec });
    const prev = new Map([
      ['silent', { vehicle_id: 'silent', _seenAtMs: NOW - STALE_VEHICLE_MS - 1 }],
      ['recent', { vehicle_id: 'recent', _seenAtMs: NOW - 1000 }],
    ]);

    const next = mergeVehicles(prev, batch, NOW);

    expect([...next.keys()].sort()).toEqual(['fresh', 'recent']);
    expect(next.get('fresh')._seenAtMs).toBe(NOW);
  });

  it('attaches crowding to known vehicles and keeps their other fields', () => {
    const prev = new Map([['v1', { vehicle_id: 'v1', route_id: '501', _seenAtMs: NOW }]]);
    const batch = emptyPending();
    batch.crowding.set('v1', { vehicle_id: 'v1', crowding_level: 'HIGH' });
    batch.crowding.set('ghost', { vehicle_id: 'ghost', crowding_level: 'LOW' });

    const next = mergeVehicles(prev, batch, NOW);

    expect(next.get('v1')).toMatchObject({ route_id: '501', crowding_level: 'HIGH' });
    expect(next.has('ghost')).toBe(false);
    expect(prev.get('v1').crowding_level).toBeUndefined(); // input not mutated
  });
});
