import { readFileSync } from 'node:fs';
import { github, requireApproval } from './policy.mjs';
import { isReleasePR, releaseDiff, signedReleaseCommit } from './release.mjs';

const { pull_request: pr } = JSON.parse(readFileSync(process.env.GITHUB_EVENT_PATH, 'utf8'));
const repo = process.env.GITHUB_REPOSITORY;

async function verifiedRelease() {
  if (!isReleasePR(pr, repo)) return false;
  const [owner, name] = repo.split('/');
  const query = `query($owner: String!, $name: String!, $sha: GitObjectID!) {
    repository(owner: $owner, name: $name) {
      object(oid: $sha) {
        ... on Commit {
          author { user { login } }
          signature { isValid wasSignedByGitHub }
        }
      }
    }
  }`;
  const response = await github('graphql', '-f', `query=${query}`, '-f', `owner=${owner}`,
    '-f', `name=${name}`, '-f', `sha=${pr.head.sha}`);
  return signedReleaseCommit(response.data.repository.object) && releaseDiff(pr, repo);
}

if (await verifiedRelease()) {
  console.log(`Verified a version-only release at ${pr.head.sha}.`);
} else {
  await requireApproval(repo, pr.head.sha);
}
