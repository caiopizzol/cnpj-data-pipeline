import childProcess from 'node:child_process';
import timers from 'node:timers/promises';
import assert from 'node:assert/strict';
import test from 'node:test';
import { verdict } from './policy.mjs';

const approved = {
  app: { id: 1768019 }, name: 'pullfrog-approval', head_sha: 'current',
  status: 'completed', conclusion: 'success',
};

test('only the Pullfrog verdict for this commit counts', () => {
  const unrelated = [
    { ...approved, head_sha: 'previous' },
    { ...approved, app: { id: 15368 } },
    { ...approved, name: 'pullfrog' },
  ];
  assert.equal(verdict(unrelated, 'current'), 'waiting');
  assert.equal(verdict([...unrelated, approved], 'current'), 'approved');
});

test('missing or unfinished reviews cannot pass', () => {
  assert.equal(verdict([], 'current'), 'waiting');
  assert.equal(verdict([{ ...approved, status: 'queued' }], 'current'), 'waiting');
});

test('a negative or ambiguous verdict blocks merging', () => {
  for (const conclusion of ['failure', 'cancelled', 'neutral', 'skipped', 'timed_out']) {
    assert.throws(() => verdict([{ ...approved, conclusion }], 'current'), /Pullfrog concluded/);
  }
  assert.throws(() => verdict([approved, approved], 'current'), /Ambiguous/);
});

test('intermittent API failures and polls share one deadline', async t => {
  let elapsed = 0;
  t.mock.method(console, 'warn', () => {});
  t.mock.method(console, 'log', () => {});
  t.mock.method(Date, 'now', () => elapsed);
  const { requireApproval } = await import('./policy.mjs?simulated-clock');
  t.mock.method(timers, 'setTimeout', async ms => { elapsed += ms; });
  let calls = 0;
  t.mock.method(childProcess, 'execFileSync', (_cmd, _args, { timeout }) => {
    assert.ok(timeout > 0 && timeout <= 30_000 && elapsed + timeout <= 900_000);
    elapsed += Math.min(10_000, timeout);
    if (++calls % 2) throw new Error('Network unavailable');
    return JSON.stringify({ check_runs: [] });
  });
  await assert.rejects(requireApproval('owner/repo', 'current'), /timed out after 15 minutes/);
  assert.equal(elapsed, 900_000);
});
