import { readFileSync } from 'node:fs';
import { github, requireApproval } from './policy.mjs';
import { isReleasePR, releaseDiff } from './release.mjs';

const { pull_request: pr } = JSON.parse(readFileSync(process.env.GITHUB_EVENT_PATH, 'utf8'));
const repo = process.env.GITHUB_REPOSITORY;

async function verifiedRelease() {
  if (!isReleasePR(pr, repo)) return false;
  const head = await github(`repos/${repo}/commits/${pr.head.sha}`);
  return head.author?.login === pr.user.login && head.commit.verification.verified &&
    releaseDiff(pr, repo);
}

if (await verifiedRelease()) {
  console.log(`Verified a version-only release at ${pr.head.sha}.`);
} else {
  await requireApproval(repo, pr.head.sha);
}
