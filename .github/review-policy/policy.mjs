import { execFileSync } from 'node:child_process';
import { setTimeout as delay } from 'node:timers/promises';

const pullfrog = 1768019;

export async function github(...args) {
  for (let attempt = 1; ; attempt++) {
    try {
      return JSON.parse(execFileSync('gh', ['api', ...args], { encoding: 'utf8', timeout: 30_000 }));
    } catch (error) {
      if (attempt >= 3) throw error;
      console.warn('GitHub API read failed, retrying.');
      await delay(2_000 * attempt);
    }
  }
}

export function verdict(runs, sha) {
  const matches = runs.filter(run =>
    run.head_sha === sha && run.app?.id === pullfrog && run.name === 'pullfrog-approval'
  );
  if (matches.length === 0) return 'waiting';
  if (matches.length !== 1) throw new Error('Ambiguous Pullfrog verdict');
  const [run] = matches;
  if (run.status !== 'completed') return 'waiting';
  if (run.conclusion !== 'success') throw new Error(`Pullfrog concluded ${run.conclusion}`);
  return 'approved';
}

export async function requireApproval(repo, sha) {
  const path = `repos/${repo}/commits/${sha}/check-runs?check_name=pullfrog-approval&app_id=${pullfrog}&filter=latest`;
  console.log(`Waiting for Pullfrog to review ${sha}`);
  for (let attempt = 0; attempt < 60; attempt++) {
    const { check_runs } = await github(path);
    if (verdict(check_runs, sha) === 'approved') {
      console.log('Pullfrog approved this commit.');
      return;
    }
    await delay(15_000);
  }
  throw new Error('No Pullfrog approval after 15 minutes. Request a review, then rerun this job.');
}
