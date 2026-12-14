const assert = require('node:assert/strict');
const { test, afterEach } = require('node:test');

const originalFetch = globalThis.fetch;
afterEach(() => { globalThis.fetch = originalFetch; });

function apiWith(fetch) {
  globalThis.fetch = fetch;
  const modulePath = process.env.DASHBOARD_TEST_MODULE;
  delete require.cache[require.resolve(modulePath)];
  return require(modulePath).api;
}
const json = (body, status = 200) => new Response(JSON.stringify(body), {
  status, headers: { 'content-type': 'application/json' },
});

test('manual action preserves request identity, payload and bearer authentication', async () => {
  const requests = [];
  const api = apiWith(async (url, init) => {
    requests.push({ url, init });
    return json(url.includes('/auth/') ? { token: 'offline-test-token' } : { ok: true });
  });
  const body = { action: 'add', symbol: 'AAA/USDT:USDT', client_request_id: 'fixed-id', notional: 12 };
  await api.manualHoldAction(body);
  assert.equal(requests[0].url, '/api/auth/bootstrap');
  assert.equal(requests[1].url, '/api/manual-hold/action');
  assert.equal(requests[1].init.method, 'POST');
  assert.equal(requests[1].init.headers.Authorization, 'Bearer offline-test-token');
  assert.deepEqual(JSON.parse(requests[1].init.body), body);
});

test('parallel actions share token bootstrap and receive separate request IDs', async () => {
  const requests = [];
  const api = apiWith(async (url, init) => {
    requests.push({ url, init });
    return json(url.includes('/auth/') ? { token: 'offline-test-token' } : { ok: true });
  });
  await Promise.all([api.manualHoldAction({ action: 'one' }), api.manualHoldWhitelist({ symbol: 'AAA' })]);
  assert.equal(requests.filter(r => r.url === '/api/auth/bootstrap').length, 1);
  const posts = requests.filter(r => r.init?.method === 'POST');
  assert.equal(posts.length, 2);
  const ids = posts.map(r => JSON.parse(r.init.body).client_request_id);
  assert.ok(ids.every(id => typeof id === 'string' && id.length > 0));
  assert.notEqual(ids[0], ids[1]);
  assert.ok(posts.every(r => r.init.headers.Authorization === 'Bearer offline-test-token'));
});

test('whitelist preserves an explicit request ID', async () => {
  let post;
  const api = apiWith(async (url, init) => {
    if (init?.method === 'POST') post = { url, init };
    return json(url.includes('/auth/') ? { token: 'offline-test-token' } : { ok: true });
  });
  await api.manualHoldWhitelist({ symbol: 'AAA', client_request_id: 'whitelist-id' });
  assert.equal(post.url, '/api/manual-hold/whitelist');
  assert.equal(JSON.parse(post.init.body).client_request_id, 'whitelist-id');
});

test('failed bootstrap cannot send a manual action', async () => {
  const urls = [];
  const api = apiWith(async url => { urls.push(url); return json({ error: '未授权' }, 401); });
  await assert.rejects(api.manualHoldAction({ action: 'add' }), /未授权/);
  assert.deepEqual(urls, ['/api/auth/bootstrap']);
});

test('connection errors do not assume a particular dashboard port', async () => {
  const api = apiWith(async () => { throw new Error('offline'); });
  await assert.rejects(api.cockpit(), error => /连不上当前观测台/.test(error.message)
    && !/:8787/.test(error.message));
});

test('HTML responses cannot be mistaken for a successful API result', async () => {
  const api = apiWith(async () => new Response('<html>unavailable</html>', {
    headers: { 'content-type': 'text/html' },
  }));
  await assert.rejects(api.cockpit(), /接口返回的不是 JSON/);
});
