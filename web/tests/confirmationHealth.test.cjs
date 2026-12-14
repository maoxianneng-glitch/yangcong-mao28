const assert = require('node:assert/strict');
const { test } = require('node:test');
const { confirmationHealth } = require(process.env.DASHBOARD_TEST_MODULE);

const view = (state, extra = {}) => confirmationHealth({
  policy: 'QUALITY_PRICE', enabled: true,
  inputs: { state, ready_symbols: 2, symbol_count: 3, fresh_quotes: 3 }, ...extra,
});

test('quote outage and partial data never produce a healthy presentation', () => {
  for (const state of ['stopped', 'degraded', 'unavailable', 'error']) {
    const result = view(state);
    assert.equal(result.attention, true);
    assert.notEqual(result.tone, 'ok');
  }
  assert.match(view('degraded').label, /2\/3/);
});

test('warmup is visible and distinct from a stopped stream', () => {
  assert.match(view('warming').label, /预热/);
  assert.equal(view('warming').tone, 'warn');
  assert.equal(view('stopped').tone, 'bad');
  assert.equal(view('ready').attention, false);
});

test('calculation errors remain visible even with fresh price inputs', () => {
  const result = view('ready', { evaluation: { attempts: 1,
    outcomes: { selected: 0, skipped: 0, unknown: 0, error: 1 },
    last_error: { reason: 'confirmation_filter_error:RuntimeError' } } });
  assert.equal(result.attention, true);
  assert.match(result.label, /计算异常/);
  assert.match(result.detail, /尝试1/);
  assert.match(result.detail, /计算异常1/);
});

test('disabled filter and empty pool do not claim input failures', () => {
  assert.equal(view('stopped', { enabled: false }).attention, false);
  assert.equal(view('idle').attention, false);
  assert.equal(confirmationHealth(undefined), null);
});

test('old backend snapshots show missing diagnostics rather than zero attempts', () => {
  const result = confirmationHealth({ policy: 'QUALITY_PRICE', enabled: true,
    health: { counts: { selected: 0, skipped: 0, unknown: 0 } } });
  assert.equal(result.attention, true);
  assert.match(result.detail, /尝试—/);
});

test('fallback is distinct from a successful price filter and missing-data rejection', () => {
  const result = view('ready', { evaluation: { attempts: 4, legacy_fallbacks: 1,
    outcomes: { selected: 1, skipped: 1, unknown: 2, error: 0 } } });
  assert.match(result.detail, /放行1/);
  assert.match(result.detail, /缺数拒绝1/);
  assert.match(result.detail, /缺数沿用原R45 1/);
});
