import { readFileSync } from 'node:fs';
import { requireApproval } from './policy.mjs';

const { pull_request: pr } = JSON.parse(readFileSync(process.env.GITHUB_EVENT_PATH, 'utf8'));
await requireApproval(process.env.GITHUB_REPOSITORY, pr.head.sha);
