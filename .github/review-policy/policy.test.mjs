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
