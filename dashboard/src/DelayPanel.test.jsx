import { fireEvent, render, screen, within } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';
import DelayPanel from './DelayPanel';

const row = (route_id, direction_id, delay_score, extra = {}) => ({
  route_id,
  direction_id,
  delay_score,
  actual_headway_minutes: 10,
  scheduled_headway_minutes: 8,
  ...extra,
});

function renderPanel(rows, onHoverRoute = () => {}) {
  const delays = new Map(rows.map((d) => [`${d.route_id}:${d.direction_id}`, d]));
  return render(<DelayPanel delays={delays} onHoverRoute={onHoverRoute} />);
}

const bodyRows = () => within(screen.getAllByRole('rowgroup')[1]).getAllByRole('row');

describe('DelayPanel', () => {
  it('shows a waiting message before the first window closes', () => {
    renderPanel([]);
    expect(screen.getByText(/waiting for the first 5-minute window/)).toBeInTheDocument();
  });

  it('lists the worst delays first, flags bunching, and colours by severity', () => {
    renderPanel([
      row('29', 0, 0.5),
      row('504', 1, 3.25, { bunching: true }),
      row('7', 0, -2.5),
    ]);

    const rows = bodyRows();
    expect(rows.map((r) => r.cells[0].textContent)).toEqual(['504←bunched', '29→', '7→']);
    expect(within(rows[0]).getByText('+3.25')).toHaveClass('score-bad');
    expect(within(rows[2]).getByText('-2.50')).toHaveClass('score-ahead');
  });

  it('re-sorts by route number (numerically) when the Route header is clicked', () => {
    renderPanel([row('504', 0, 1), row('29', 0, 2), row('7', 0, 3)]);
    fireEvent.click(screen.getByRole('columnheader', { name: /^Route/ }));
    expect(bodyRows().map((r) => r.cells[0].textContent)).toEqual(['7→', '29→', '504→']);
  });

  it('reports the hovered route so the map can highlight it', () => {
    const onHoverRoute = vi.fn();
    renderPanel([row('504', 0, 1)], onHoverRoute);
    fireEvent.mouseEnter(bodyRows()[0]);
    fireEvent.mouseLeave(bodyRows()[0]);
    expect(onHoverRoute.mock.calls).toEqual([['504'], [null]]);
  });
});
