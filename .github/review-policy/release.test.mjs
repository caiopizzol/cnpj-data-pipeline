import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { isReleasePR, releaseDiff, signedReleaseCommit } from './release.mjs';

const repo = 'owner/repo';
const head = { repo: { full_name: repo }, ref: 'release-please--branches--main' };
const release = { head, user: { login: 'github-actions[bot]' }, base: { ref: 'main' } };

test('a release must come from the bot and the same repository', () => {
  assert.ok(isReleasePR(release, repo));
  for (const change of [
    { user: { login: 'someone' } }, { base: { ref: 'other' } },
    { head: { ...head, ref: 'other' } }, { head: { ...head, repo: { full_name: 'fork/repo' } } },
  ]) assert.ok(!isReleasePR({ ...release, ...change }, repo));
});

test('GitHub must sign the commit attributed to the bot', () => {
  const author = { user: release.user };
  const signature = { isValid: true, wasSignedByGitHub: true };
  assert.ok(signedReleaseCommit({ author, signature }));
  assert.ok(!signedReleaseCommit({ author, signature: null }));
  assert.ok(!signedReleaseCommit({ author, signature: { ...signature, wasSignedByGitHub: false } }));
  assert.ok(!signedReleaseCommit({ author, signature: { ...signature, isValid: false } }));
  assert.ok(!signedReleaseCommit({ author: { user: { login: 'someone' } }, signature }));
});

function files(version) {
  const project = `name = "cnpj-data-pipeline"\nversion = "${version}"\n`;
  const history = '## [1.0.0](old)\n\nOriginal release\n';
  const entry = `## [${version}](https://github.com/${repo}/compare/v1.0.0...v${version}) (2026-12-16)\n\n* Fix\n\n`;
  return {
    '.release-please-manifest.json': `{\n  ".": "${version}"\n}\n`,
    'CHANGELOG.md': '# CHANGELOG\n\n<!-- version list -->\n\n' + (version === '1.0.0' ? '' : entry) + history,
    'pyproject.toml': '[project]\n' + project,
    'uv.lock': '[[package]]\n' + project + '[[package]]\nname = "dependency"\nversion = "1.0.0"\n',
  };
}

test('only a single coherent version bump and prepended changelog qualify', t => {
  const cwd = mkdtempSync(join(tmpdir(), 'review-policy-'));
  t.after(() => rmSync(cwd, { recursive: true, force: true }));
  const git = (...args) => execFileSync('git', args, { cwd, encoding: 'utf8' }).trim();
  git('init', '-q', '-b', 'main');
  git('config', 'user.name', 'test');
  git('config', 'user.email', 'test@example.org');
  function commit(contents, ...parents) {
    for (const [name, text] of Object.entries(contents)) writeFileSync(join(cwd, name), text);
    git('add', '.');
    return git('commit-tree', git('write-tree'), '-m', 'release', ...parents);
  }
  const base = commit(files('1.0.0'));
  const check = (sha, target = base) => releaseDiff({ base: { sha: target }, head: { sha } }, repo, cwd);
  const next = files('1.0.1');
  const valid = commit(next, '-p', base);
  assert.ok(check(valid));
  const advanced = files('1.0.0');
  advanced['pyproject.toml'] += 'requires-python = ">=3.11"\n';
  assert.ok(check(valid, commit(advanced, '-p', base)));
  assert.ok(!check(valid, commit(files('1.1.0'), '-p', base)));
  assert.ok(check(commit(files('2.0.0'), '-p', base)));
  assert.ok(!check(commit(next, '-p', valid)));
  for (const change of [
    files('1.0.3'),
    { 'uv.lock': next['uv.lock'].replace('1.0.0', '1.0.1') },
    { 'pyproject.toml': next['pyproject.toml'].replace('1.0.1', '1.0.2') },
    { 'pyproject.toml': next['pyproject.toml'] + 'dependencies = ["extra"]\n' },
    { 'CHANGELOG.md': next['CHANGELOG.md'].replace('Original', 'Rewritten') },
    { 'CHANGELOG.md': next['CHANGELOG.md'].replace('1.0.1', '1.0.2') },
    { 'CHANGELOG.md': next['CHANGELOG.md'].replace('* Fix', '* Fix\n\n  ##\t[1.0.2](extra)') },
    { 'main.py': 'changed' },
  ]) assert.ok(!check(commit({ ...next, ...change }, '-p', base)), JSON.stringify(change));
  git('read-tree', valid);
  git('update-index', '--chmod=+x', 'pyproject.toml');
  assert.ok(!check(git('commit-tree', git('write-tree'), '-m', 'mode', '-p', base)));
});
