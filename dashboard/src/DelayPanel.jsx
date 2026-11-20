import { useMemo, useState } from 'react';

function scoreClass(score) {
  if (score >= 2) return 'score-bad';
  if (score <= -2) return 'score-ahead';
  return 'score-ok';
}

export default function DelayPanel({ delays, onHoverRoute }) {
  const [sortKey, setSortKey] = useState('delay_score');
  const [sortDir, setSortDir] = useState(-1);

  const rows = useMemo(() => {
    const list = Array.from(delays.values());
    list.sort((a, b) => {
      if (sortKey === 'route_id') {
        const byRoute = String(a.route_id).localeCompare(String(b.route_id), undefined, { numeric: true });
        return sortDir * (byRoute !== 0 ? byRoute : a.direction_id - b.direction_id);
      }
      return sortDir * (a.delay_score - b.delay_score);
    });
    return list;
  }, [delays, sortKey, sortDir]);

  const toggleSort = (key) => {
    if (key === sortKey) {
      setSortDir(-sortDir);
    } else {
      setSortKey(key);
      setSortDir(key === 'route_id' ? 1 : -1);
    }
  };

  const arrow = (key) => (sortKey === key ? (sortDir > 0 ? ' ▲' : ' ▼') : '');

  return (
    <div className="panel delay-panel">
      <h2>Route delays <span className="hint">(per direction · hover a row to see stops)</span></h2>
      <table>
        <thead>
          <tr>
            <th onClick={() => toggleSort('route_id')}>Route{arrow('route_id')}</th>
            <th onClick={() => toggleSort('delay_score')}>Delay score{arrow('delay_score')}</th>
            <th>Actual / scheduled (min)</th>
          </tr>
        </thead>
        <tbody>
          {rows.map((d) => (
            <tr
              key={`${d.route_id}:${d.direction_id}`}
              onMouseEnter={() => onHoverRoute(d.route_id)}
              onMouseLeave={() => onHoverRoute(null)}
            >
              <td className="route-cell">
                {d.route_id}
                <span className="dir-badge" title={`direction ${d.direction_id}`}>
                  {d.direction_id === 0 ? '→' : '←'}
                </span>
                {d.bunching && (
                  <span className="bunch-badge" title="Vehicles bunched: a tight cluster with a long gap elsewhere">
                    bunched
                  </span>
                )}
              </td>
              <td className={scoreClass(d.delay_score)}>
                {d.delay_score > 0 ? '+' : ''}{d.delay_score?.toFixed(2)}
              </td>
              <td className="dim">
                {d.actual_headway_minutes?.toFixed(1)} / {d.scheduled_headway_minutes?.toFixed(1)}
              </td>
            </tr>
          ))}
          {rows.length === 0 && (
            <tr><td colSpan="3" className="dim">waiting for the first 5-minute window…</td></tr>
          )}
        </tbody>
      </table>
    </div>
  );
}
