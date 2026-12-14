import assert from 'node:assert/strict';
import { test, afterEach } from 'node:test';
import { fileURLToPath } from 'node:url';
import { loadConfigFromFile } from 'vite';

const savedPort = process.env.DASHBOARD_PORT;
afterEach(() => {
  if (savedPort === undefined) delete process.env.DASHBOARD_PORT;
  else process.env.DASHBOARD_PORT = savedPort;
});
const configFile = fileURLToPath(new URL('../vite.config.ts', import.meta.url));
const load = () => loadConfigFromFile({ command: 'serve', mode: 'development' }, configFile);

test('development proxy follows the configured dashboard on both hosts', async () => {
  for (const port of ['8787', '8788']) {
    process.env.DASHBOARD_PORT = port;
    const { config } = await load();
    assert.equal(config.server.proxy['/api'].target, `http://127.0.0.1:${port}`);
  }
});

test('invalid dashboard ports cannot produce a misleading proxy target', async () => {
  process.env.DASHBOARD_PORT = 'not-a-port';
  await assert.rejects(load(), /DASHBOARD_PORT 必须是有效端口/);
});
