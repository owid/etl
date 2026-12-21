import { execFileSync } from 'child_process';
import { findPullRequest, GhRunner, PullRequestLookup } from './githubSync';
import { readOnlyGit } from './previousVersion';

export interface ReviewBase {
    ref: string;
    label: string;
}

const comparisons = new Map<string, string>();

function isCommit(root: string, oid: string, ancestor = false): boolean {
    if (!/^[\da-f]{40}$/.test(oid)) {
        return false;
    }
    const args = ancestor ? ['merge-base', '--is-ancestor', oid, 'HEAD'] : ['cat-file', '-e', oid + '^{commit}'];
    try {
        execFileSync('git', args, { cwd: root, env: readOnlyGit, stdio: 'ignore' });
        return true;
    } catch {
        return false;
    }
}

/** Pin the comparison to a commit without changing any refs. Explicit bases and offline scans stay local. */
export async function resolveBase(
    root: string,
    baseRef: string,
    run?: GhRunner,
    lookup?: Promise<PullRequestLookup>
): Promise<ReviewBase> {
    if (!run || baseRef !== 'origin/master') {
        return { ref: baseRef, label: baseRef };
    }
    const { pr, reason } = await (lookup ?? findPullRequest(run));
    const fallback = pr ? `origin/${pr.baseRefName}` : baseRef;
    const local = (why: string) => ({ ref: fallback, label: `${fallback} (local, ${why})` });
    if (!pr) {
        return local(reason ?? 'no open PR');
    }
    const label = `PR #${pr.number} → ${pr.baseRefName}`;
    // A local merge-base against the actual target also handles rebases and unpushed commits.
    if (isCommit(root, pr.baseRefOid)) {
        return { ref: pr.baseRefOid, label };
    }
    if (!isCommit(root, pr.headRefOid, true)) {
        return local('PR head differs from local history, check the base');
    }
    const key = `${pr.baseRefOid}...${pr.headRefOid}`;
    let sha = comparisons.get(key);
    if (!sha) {
        try {
            const result = await run([
                'api',
                `repos/{owner}/{repo}/compare/${key}?per_page=1`,
                '--jq',
                '.merge_base_commit.sha',
            ]);
            if (result.code === 0) {
                sha = result.stdout.trim();
            }
        } catch (error) {
            return local(`GitHub comparison failed: ${error}`);
        }
    }
    if (!sha || !isCommit(root, sha, true)) {
        return local('PR merge base unavailable, check your local history');
    }
    comparisons.set(key, sha);
    return { ref: sha, label };
}
