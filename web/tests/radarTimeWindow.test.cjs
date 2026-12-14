const assert = require("node:assert/strict");
const test = require("node:test");
const { fullRadarViewport, moveRadarWindow, radarWindow, zoomRadarWindow, RADAR_HISTORY } =
  require(process.env.DASHBOARD_TEST_MODULE);

const minute = 60;
const now = 1_795_100_020;
const get = (viewport, step = minute) => radarWindow(now, viewport, step);

test("starts on a rolling day including the current minute", () => {
  const bounds = get(fullRadarViewport);
  assert.equal(bounds.span, RADAR_HISTORY);
  assert.equal(bounds.end - bounds.start, RADAR_HISTORY);
  assert.ok(bounds.end > now);
  assert.equal(get(fullRadarViewport, 14_400).end, bounds.end);
});

test("zoom keeps the timestamp under the cursor and stays in available history", () => {
  const view = get(fullRadarViewport);
  const anchor = 0.25;
  const zoomed = get(zoomRadarWindow(now, fullRadarViewport, minute, 0.5, anchor));
  assert.equal(zoomed.span, RADAR_HISTORY / 2);
  assert.ok(Math.abs(view.start + anchor * view.span - (zoomed.start + anchor * zoomed.span)) <= minute);
  const right = zoomRadarWindow(now, fullRadarViewport, minute, 0.5, 1);
  assert.equal(right.end, null);
});

test("drag clamps at both ends and reaching latest restores live following", () => {
  const zoomed = zoomRadarWindow(now, fullRadarViewport, minute, 0.25, 0.5);
  const left = moveRadarWindow(now, zoomed, minute, 1);
  assert.equal(get(left).start, get(fullRadarViewport).start);
  assert.equal(moveRadarWindow(now, left, minute, now + RADAR_HISTORY).end, null);
  assert.equal(radarWindow(now + 600, left, minute).start, get(left).start + 600);
});

test("changing candle size keeps the same end when the interval permits it", () => {
  const zoomed = zoomRadarWindow(now, fullRadarViewport, minute, 0.75, 0.5);
  assert.equal(get(zoomed, 14_400).end, get(zoomed).end);
  const tiny = zoomRadarWindow(now, fullRadarViewport, 14_400, 0.01, 0.5);
  assert.equal(tiny.span, 14_400 * 3);
});
