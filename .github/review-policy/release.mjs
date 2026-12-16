import { execFileSync } from 'node:child_process';

const manifest = '.release-please-manifest.json';
const paths = [manifest, 'pyproject.toml', 'uv.lock'];
const bot = 'github-actions[bot]';

export function isReleasePR(pr, repo) {
  return pr.user.login === bot && pr.base.ref === 'main' &&
    pr.head.repo?.full_name === repo && pr.head.ref === 'release-please--branches--main';
}

export function signedReleaseCommit(head) {
  return head?.author?.user?.login === bot &&
    head.signature?.isValid === true && head.signature.wasSignedByGitHub === true;
}

function version(contents) {
  return /^\{\n  "\.": "((?:0|[1-9]\d*)\.(?:0|[1-9]\d*)\.(?:0|[1-9]\d*))"\n\}\n$/.exec(contents)?.[1];
}

function bumped(before, after) {
  const [major, minor, patch] = before.split('.').map(Number);
  return [`${major + 1}.0.0`, `${major}.${minor + 1}.0`, `${major}.${minor}.${patch + 1}`].includes(after);
}

export function releaseDiff(pr, cwd = '.') {
  const git = (...args) => execFileSync('git', args, { cwd, encoding: 'utf8' });
  const head = pr.head.sha;
  const base = git('merge-base', pr.base.sha, head).trim();
  if (git('show', '-s', '--format=%P', head).trim() !== base) return false;

  const names = git('diff', '--no-renames', '--name-only', '-z', base, head);
  if (names !== paths.join('\0') + '\0' || git('diff', '--summary', base, head)) return false;

  const read = (rev, path) => git('show', `${rev}:${path}`);
  const before = version(read(base, manifest));
  const after = version(read(head, manifest));
  if (!before || !after || !bumped(before, after)) return false;
  if (before !== version(read(pr.base.sha, manifest))) return false;

  for (const [path, prefix] of [
    ['pyproject.toml', '[project]'],
    ['uv.lock', '[[package]]'],
  ]) {
    const original = read(base, path);
    const project = `${prefix}\nname = "cnpj-data-pipeline"\nversion = "`;
    const expected = original.replace(project + before + '"\n', project + after + '"\n');
    if (expected === original || read(head, path) !== expected) return false;
  }
  return true;
}
