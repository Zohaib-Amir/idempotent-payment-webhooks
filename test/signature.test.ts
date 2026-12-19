import assert from 'node:assert/strict';
import { test } from 'node:test';
import { sign, verify } from '../src/signature.js';

const secret = 'test-secret';
const body = '{"id":"evt_1"}';
const t = 1_767_225_600;

test('accepts a valid signature inside the 300 s window', () => {
  assert.deepEqual(verify(secret, sign(secret, t, body), body, t + 300), { ok: true });
});

test('rejects a changed body, a changed timestamp or the wrong secret', () => {
  const bad = { ok: false, reason: 'bad-signature' };
  assert.deepEqual(verify(secret, sign(secret, t, body), body.replace('1', '2'), t), bad);
  assert.deepEqual(verify(secret, sign(secret, t, body).replace(`t=${t}`, `t=${t + 900}`), body, t + 900), bad);
  assert.deepEqual(verify(secret, sign('other-secret', t, body), body, t), bad);
});

test('rejects a timestamp outside the window in either direction', () => {
  const stale = { ok: false, reason: 'stale' };
  assert.deepEqual(verify(secret, sign(secret, t, body), body, t + 301), stale);
  assert.deepEqual(verify(secret, sign(secret, t, body), body, t - 301), stale);
});

test('rejects malformed headers', () => {
  for (const header of ['', 'v1=abcd', `t=${t}`, 't=soon,v1=abcd', `t=${t},v1=zz`]) {
    assert.deepEqual(verify(secret, header, body, t), { ok: false, reason: 'malformed' }, header);
  }
});
