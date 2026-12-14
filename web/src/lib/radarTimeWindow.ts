export const RADAR_HISTORY = 24 * 3600;
const MINUTE = 60;

export type RadarViewport = { span: number; end: number | null };

export const fullRadarViewport: RadarViewport = { span: RADAR_HISTORY, end: null };

function clamp(value: number, min: number, max: number) {
  return Math.min(max, Math.max(min, value));
}

export function radarWindow(now: number, viewport: RadarViewport, step: number) {
  const live = Math.floor(now / MINUTE) * MINUTE + MINUTE;
  const earliest = live - RADAR_HISTORY;
  const minSpan = Math.min(RADAR_HISTORY, Math.max(15 * MINUTE, step * 3));
  const span = clamp(Math.round(viewport.span / MINUTE) * MINUTE, minSpan, RADAR_HISTORY);
  const end = clamp(Math.round((viewport.end ?? live) / MINUTE) * MINUTE, earliest + span, live);
  return { start: end - span, end, live, earliest, span, minSpan };
}

export function moveRadarWindow(now: number, viewport: RadarViewport, step: number, end: number) {
  const view = radarWindow(now, { end, span: viewport.span }, step);
  return { span: view.span, end: view.end === view.live ? null : view.end };
}

export function zoomRadarWindow(now: number, viewport: RadarViewport, step: number, scale: number, anchor: number) {
  const view = radarWindow(now, viewport, step);
  const span = clamp(Math.round(view.span * scale / MINUTE) * MINUTE, view.minSpan, RADAR_HISTORY);
  const fraction = clamp(anchor, 0, 1);
  const end = view.start + view.span * fraction + span * (1 - fraction);
  return moveRadarWindow(now, { span, end }, step, end);
}
