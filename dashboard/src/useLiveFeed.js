import { useCallback, useEffect, useRef, useState } from 'react';
import { applyMessage, delayKey, emptyPending, mergeMap, mergeVehicles } from './feedState';

// Kafka poll cycles arrive as bursts of individual WS messages (one per
// vehicle); rendering per-message would thrash React. Updates accumulate in a
// ref and flush to state on a short interval instead.
const FLUSH_INTERVAL_MS = 500;
const BACKOFF_START_MS = 1000;
const BACKOFF_CAP_MS = 30000;

// Debug aid: per-type counts of received WS messages, inspectable from the
// browser console as window.__feedStats.
const feedStats = {};
if (typeof window !== 'undefined') {
  window.__feedStats = feedStats;
}

export default function useLiveFeed() {
  const [status, setStatus] = useState('reconnecting');
  const [vehicles, setVehicles] = useState(() => new Map());
  const [delays, setDelays] = useState(() => new Map());
  const [alerts, setAlerts] = useState(() => new Map());
  const [ripples, setRipples] = useState(() => new Map());

  const wsRef = useRef(null);
  const backoffRef = useRef(BACKOFF_START_MS);
  const pendingRef = useRef(emptyPending());
  const disposedRef = useRef(false);

  const applySnapshot = useCallback((snap) => {
    const toMap = (items, keyFn, stamp) => {
      const m = new Map();
      (items || []).forEach((x) => {
        if (!x) return;
        const k = typeof keyFn === 'function' ? keyFn(x) : x[keyFn];
        if (k == null) return;
        m.set(k, stamp ? { ...x, _seenAtMs: Date.now() } : x);
      });
      return m;
    };
    pendingRef.current = emptyPending();
    setVehicles(toMap(snap.vehicles, 'vehicle_id', true));
    setDelays(toMap(snap.delays, delayKey));
    setAlerts(toMap(snap.alerts, 'alert_id'));
    setRipples(toMap(snap.ripples, 'ripple_id'));
  }, []);

  useEffect(() => {
    disposedRef.current = false;

    function connect() {
      const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
      const ws = new WebSocket(`${proto}//${window.location.host}/ws/live`);
      wsRef.current = ws;

      ws.onopen = () => {
        setStatus('connected');
        backoffRef.current = BACKOFF_START_MS;
        // The WS sends its own snapshot on connect, but if the gateway
        // restarted while we were reconnecting, an explicit REST resync
        // guards against any state raced in between.
        fetch('/api/snapshot')
          .then((r) => r.json())
          .then(applySnapshot)
          .catch(() => {});
      };

      ws.onmessage = (event) => {
        let msg;
        try {
          msg = JSON.parse(event.data);
        } catch {
          return;
        }
        feedStats[msg.type] = (feedStats[msg.type] || 0) + 1;
        if (msg.type === 'snapshot') {
          applySnapshot(msg);
        } else {
          applyMessage(pendingRef.current, msg);
        }
      };

      ws.onclose = () => {
        if (disposedRef.current) return;
        setStatus('reconnecting');
        const delay = backoffRef.current;
        backoffRef.current = Math.min(delay * 2, BACKOFF_CAP_MS);
        setTimeout(() => {
          if (!disposedRef.current) connect();
        }, delay);
      };

      ws.onerror = () => {
        try {
          ws.close();
        } catch {
          /* already closed */
        }
      };
    }

    connect();

    const flusher = setInterval(() => {
      // Detach the accumulated batch FIRST: React batches setState from
      // intervals, so the updater closures below run later, at render time.
      // If we mutated/reset the pending maps after calling setState (the
      // original bug), the updaters would see already-emptied maps and every
      // live update would be silently discarded.
      const batch = pendingRef.current;
      pendingRef.current = emptyPending();

      // Vehicles flush runs every tick even with an empty batch so the
      // staleness prune keeps working when the feed goes quiet.
      setVehicles((prev) => mergeVehicles(prev, batch, Date.now()));
      if (batch.delays.size) setDelays((prev) => mergeMap(prev, batch.delays));
      if (batch.alerts.size) setAlerts((prev) => mergeMap(prev, batch.alerts));
      if (batch.ripples.size) setRipples((prev) => mergeMap(prev, batch.ripples));
    }, FLUSH_INTERVAL_MS);

    return () => {
      disposedRef.current = true;
      clearInterval(flusher);
      wsRef.current?.close();
    };
  }, [applySnapshot]);

  return { status, vehicles, delays, alerts, ripples };
}
