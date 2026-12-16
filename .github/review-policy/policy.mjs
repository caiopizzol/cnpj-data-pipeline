import childProcess from 'node:child_process';
import timers from 'node:timers/promises';

const pullfrog = 1768019;
const deadline = Date.now() + 15 * 60_000;

function remaining(limit) {
  const ms = deadline - Date.now();
  if (ms <= 0) throw new Error('Review policy timed out after 15 minutes. Check Pullfrog and rerun this job.');
  return Math.min(ms, limit);
}

export async function github(...args) {
  for (let attempt = 1; ; attempt++) {
    const timeout = remaining(30_000);
    try {
      return JSON.parse(childProcess.execFileSync('gh', ['api', ...args], { encoding: 'utf8', timeout }));
    } catch (error) {
      if (attempt >= 3) throw error;
      console.warn('GitHub API read failed, retrying.');
      await timers.setTimeout(remaining(2_000 * attempt));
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
  while (true) {
    const { check_runs } = await github(path);
    if (verdict(check_runs, sha) === 'approved') {
      console.log('Pullfrog approved this commit.');
      return;
    }
    await timers.setTimeout(remaining(15_000));
  }
}
