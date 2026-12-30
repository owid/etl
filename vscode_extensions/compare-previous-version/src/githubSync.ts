/**
 * Read and set GitHub's "Viewed" state of the files of the branch's pull request, through the GitHub CLI (gh) and
 * the user's own gh login. No VS Code dependency, so that it can be tested on its own.
 */
import { spawn } from 'child_process';
import { changedOnTarget, FileReport, ReviewReport } from './versionDiff';

/** GitHub can represent one replacement as a rename, or as a deletion plus an addition. */
export function reviewPaths(file: FileReport, states?: Map<string, ViewedState>): string[] {
    const paths = [file.path];
    if (file.replacesDeleted && file.previousPath && (!states || states.has(file.path))) {
        paths.push(file.previousPath);
    }
    return states ? paths.filter((p) => states.has(p)) : paths;
}

export type ViewedState = 'VIEWED' | 'UNVIEWED' | 'DISMISSED';

export interface PullRequest {
    mergeable?: 'MERGEABLE' | 'CONFLICTING' | 'UNKNOWN';
    baseRefName: string;
    baseRefOid: string;
    headRefOid: string;
    id: string;
    number: number;
    url: string;
}

export interface GhResult {
    code: number;
    stdout: string;
    stderr: string;
}

export type GhRunner = (args: string[], input?: string) => Promise<GhResult>;

export function ghRunner(cwd: string, ghPath: string): GhRunner {
    return (args, input) =>
        new Promise((resolve, reject) => {
            // The first scan waits for the base lookup. Bound it even when the network is down.
            const child = spawn(ghPath, args, {
                cwd,
                timeout: args[0] === 'pr' || args[1]?.includes('/compare/') ? 10000 : undefined,
                env: { ...process.env, GH_PROMPT_DISABLED: '1', NO_COLOR: '1' },
            });
            let stdout = '';
            let stderr = '';
            child.stdout.on('data', (chunk) => (stdout += chunk));
            child.stderr.on('data', (chunk) => (stderr += chunk));
            child.on('error', reject);
            child.on('close', (code) => resolve({ code: code ?? 1, stdout, stderr }));
            child.stdin.end(input ?? '');
        });
}

export interface MergedPullRequest {
    number: number;
    url: string;
    // The last commit of the pull request's branch.
    headSha: string;
}

export interface PullRequestLookup {
    // The open pull request of the branch.
    pr?: PullRequest;
    // The merged pull request of the branch, or (at a detached HEAD) a merged one that has the commit.
    merged?: MergedPullRequest;
    // Why there is no open pull request, to show to the user.
    reason?: string;
}

/**
 * The pull request of the current branch: the open one, or the merged one with the reason there is no open one. At a
 * detached HEAD (pass its commit), the merged pull request that has that commit, if any.
 */
export async function findPullRequest(run: GhRunner, detachedHead?: string): Promise<PullRequestLookup> {
    let result: GhResult;
    try {
        result = detachedHead
            ? await run(['pr', 'list', '--state', 'merged', '--search', detachedHead, '--json', 'number,url,headRefOid'])
            : await run(['pr', 'view', '--json', 'id,number,url,state,headRefOid,baseRefName,baseRefOid,mergeable']);
    } catch (error) {
        const code = (error as NodeJS.ErrnoException).code;
        return { reason: code === 'ENOENT' ? 'the GitHub CLI (gh) was not found' : `gh failed (${error})` };
    }
    if (detachedHead && result.code === 0) {
        const found = JSON.parse(result.stdout)[0];
        return {
            merged: found ? { number: found.number, url: found.url, headSha: found.headRefOid } : undefined,
            reason: found ? `its commit is in pull request #${found.number}, which is merged` : 'HEAD is detached',
        };
    }
    if (result.code !== 0) {
        const message = result.stderr.trim().split('\n')[0];
        if (/no pull requests found/i.test(message)) {
            return { reason: 'this branch has no pull request' };
        }
        if (/auth|log ?in|token/i.test(message)) {
            return { reason: `gh is not logged in (${message})` };
        }
        return { reason: `gh could not find the pull request (${message})` };
    }
    const data = JSON.parse(result.stdout);
    if (data.state !== 'OPEN') {
        return {
            merged:
                data.state === 'MERGED' ? { number: data.number, url: data.url, headSha: data.headRefOid } : undefined,
            reason: `the pull request of this branch (#${data.number}) is ${String(data.state).toLowerCase()}`,
        };
    }
    return { pr: data };
}

interface GraphqlResponse {
    data?: Record<string, unknown> | null;
    errors?: { message: string; path?: (string | number)[] }[];
}

async function graphql(run: GhRunner, query: string, variables: Record<string, unknown>): Promise<GraphqlResponse> {
    const result = await run(['api', 'graphql', '--input', '-'], JSON.stringify({ query, variables }));
    try {
        return JSON.parse(result.stdout) as GraphqlResponse;
    } catch {
        throw new Error(result.stderr.trim() || `gh exited with code ${result.code}`);
    }
}

/** Check only pushed files and their historical counterparts. Keep one result per checkout across rescans. */
export class TargetChanges {
    private last?: { key: string; changed: Set<string> };

    async check(run: GhRunner, pr: PullRequest, report: ReviewReport, review: ReviewState): Promise<Set<string>> {
        const { baseRef, mergeBase, files } = report;
        const { states: pushed, targetOid: target } = review;
        // The PR's baseRefOid can stay at the merge base while the target branch advances.
        if (target === mergeBase || (baseRef !== pr.baseRefOid && baseRef !== mergeBase)) {
            return new Set();
        }
        if (!target || !/^[\da-f]{40}$/.test(target)) {
            throw new Error('target branch unavailable');
        }
        const paths = files
            .filter((file) => pushed.has(file.path))
            .flatMap(({ path, previousPath }) => (previousPath ? [path, previousPath] : [path]));
        if (!paths.length) {
            return new Set();
        }
        // A missing target commit in this checkout falls through to the read-only GitHub check.
        const local = await changedOnTarget(report.root, mergeBase, target).catch(() => undefined);
        if (local) {
            return new Set(paths.filter((path) => local.has(path)));
        }

        // The target isn't local. One bounded read of object IDs avoids the compare API's 300-file limit.
        const names = [...new Set(paths)].sort();
        if (names.length > 100) {
            throw new Error('too many paths for one remote check');
        }
        const key = JSON.stringify([mergeBase, target, names]);
        if (this.last?.key === key) {
            return this.last.changed;
        }
        const fields = names.map(
            (path, i) => `b${i}: object(expression: ${JSON.stringify(mergeBase + ':' + path)}) { oid }
                          t${i}: object(expression: ${JSON.stringify(target + ':' + path)}) { oid }`
        );
        const query = `query($id: ID!) {
            node(id: $id) { ... on PullRequest { baseRepository { ${fields.join('\n')} } } }
        }`;
        const response = await graphql(run, query, { id: pr.id });
        type Objects = Record<string, { oid: string } | null>;
        const objects = (response.data?.node as { baseRepository?: Objects } | null)?.baseRepository;
        // A null object means the path is absent. A missing field or a failed lookup proves nothing.
        if (response.errors?.length || !objects || Object.keys(objects).length !== names.length * 2) {
            throw new Error('incomplete target file check');
        }
        const changed = new Set(names.filter((_, i) => objects[`b${i}`]?.oid !== objects[`t${i}`]?.oid));
        this.last = { key, changed };
        return changed;
    }
}

export interface ReviewState {
    states: Map<string, ViewedState>;
    targetOid?: string;
}

/** Read the live target alongside Viewed states, without another request or delaying the initial scan. */
export async function fetchReviewState(run: GhRunner, pullRequestId: string): Promise<ReviewState> {
    const query = `query($id: ID!, $after: String) {
        node(id: $id) { ... on PullRequest {
            baseRef { target { oid } }
            files(first: 100, after: $after) { pageInfo { hasNextPage endCursor } nodes { path viewerViewedState } }
        } }
    }`;
    const states = new Map<string, ViewedState>();
    let after: string | null = null;
    for (;;) {
        const response = await graphql(run, query, { id: pullRequestId, after });
        // A failure confined to the optional branch lookup must not disable Viewed sync.
        const error = response.errors?.find(({ path }) => path?.[0] !== 'node' || path[1] !== 'baseRef');
        if (error || !response.data) {
            throw new Error(error?.message ?? 'empty response from GitHub');
        }
        const { files, baseRef } = response.data.node as { files: FilesPage; baseRef?: { target?: { oid: string } } };
        for (const node of files.nodes) {
            states.set(node.path, node.viewerViewedState);
        }
        if (!files.pageInfo.hasNextPage) {
            return { states, targetOid: baseRef?.target?.oid };
        }
        after = files.pageInfo.endCursor;
    }
}

interface FilesPage {
    pageInfo: { hasNextPage: boolean; endCursor: string };
    nodes: { path: string; viewerViewedState: ViewedState }[];
}

export interface SetViewedResult {
    succeeded: { path: string; viewed: boolean }[];
    failed: { path: string; viewed: boolean; message: string }[];
}

/** Mark (or unmark) several files as viewed, in a single GraphQL request with one aliased mutation per file. */
export async function setViewed(
    run: GhRunner,
    pullRequestId: string,
    changes: { path: string; viewed: boolean }[]
): Promise<SetViewedResult> {
    const variables: Record<string, string> = { pr: pullRequestId };
    const declarations = ['$pr: ID!'];
    const fields: string[] = [];
    changes.forEach((change, index) => {
        variables[`p${index}`] = change.path;
        declarations.push(`$p${index}: String!`);
        const mutation = change.viewed ? 'markFileAsViewed' : 'unmarkFileAsViewed';
        fields.push(`f${index}: ${mutation}(input: {pullRequestId: $pr, path: $p${index}}) { clientMutationId }`);
    });
    const query = `mutation(${declarations.join(', ')}) { ${fields.join(' ')} }`;

    let response: GraphqlResponse;
    try {
        response = await graphql(run, query, variables);
    } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        return { succeeded: [], failed: changes.map((change) => ({ ...change, message })) };
    }
    const errorByAlias = new Map<string, string>();
    let generalError: string | undefined;
    for (const error of response.errors ?? []) {
        const alias = error.path?.[0];
        if (typeof alias === 'string' && /^f\d+$/.test(alias)) {
            errorByAlias.set(alias, error.message);
        } else {
            generalError = error.message;
        }
    }
    const result: SetViewedResult = { succeeded: [], failed: [] };
    changes.forEach((change, index) => {
        const alias = `f${index}`;
        const done = response.data?.[alias] !== undefined && response.data?.[alias] !== null;
        if (done && !errorByAlias.has(alias)) {
            result.succeeded.push(change);
        } else {
            result.failed.push({ ...change, message: errorByAlias.get(alias) ?? generalError ?? 'no result from GitHub' });
        }
    });
    return result;
}

export interface SyncOptions {
    // Files per GraphQL request, pause between requests, and wait before sending (to group quick clicks).
    batchSize: number;
    pauseMs: number;
    debounceMs: number;
}

// At most 20 files every 4 seconds (300 a minute), well below GitHub's limits for mutations.
const DEFAULT_SYNC_OPTIONS: SyncOptions = { batchSize: 20, pauseMs: 4000, debounceMs: 400 };

/**
 * Queue of Viewed changes for one pull request. Changes to the same file are merged (the last one wins), and they are
 * sent in batches, one request at a time, with a pause between requests.
 */
export class ViewedSync {
    private readonly queue = new Map<string, boolean>();
    private readonly inFlight = new Set<string>();
    private timer: NodeJS.Timeout | undefined;
    private flushing: Promise<void> | undefined;
    private readonly options: SyncOptions;

    constructor(
        private readonly run: GhRunner,
        readonly pullRequest: PullRequest,
        // Called after each request, and once at the end of each flush with all the failures of that flush.
        private readonly onBatch: (result: SetViewedResult) => void,
        private readonly onFlushEnd: (failed: SetViewedResult['failed']) => void,
        private readonly wrapFlush: (work: () => Promise<void>) => Promise<void> = (work) => work(),
        options: Partial<SyncOptions> = {}
    ) {
        this.options = { ...DEFAULT_SYNC_OPTIONS, ...options };
    }

    enqueue(path: string, viewed: boolean): void {
        this.queue.set(path, viewed);
        this.schedule();
    }

    dequeue(path: string): void {
        this.queue.delete(path);
    }

    isBusyWith(path: string): boolean {
        return this.queue.has(path) || this.inFlight.has(path);
    }

    /** Send everything queued now, and resolve when the queue is empty. */
    flushNow(): Promise<void> {
        if (this.timer) {
            clearTimeout(this.timer);
            this.timer = undefined;
        }
        if (!this.flushing) {
            this.flushing = this.wrapFlush(() => this.drain()).finally(() => {
                this.flushing = undefined;
                if (this.queue.size > 0) {
                    this.schedule();
                }
            });
        }
        return this.flushing;
    }

    private schedule(): void {
        if (this.flushing || this.timer) {
            return;
        }
        this.timer = setTimeout(() => {
            this.timer = undefined;
            void this.flushNow();
        }, this.options.debounceMs);
    }

    private async drain(): Promise<void> {
        const failed: SetViewedResult['failed'] = [];
        let first = true;
        while (this.queue.size > 0) {
            if (!first) {
                await new Promise((resolve) => setTimeout(resolve, this.options.pauseMs));
            }
            first = false;
            const batch = [...this.queue.entries()].slice(0, this.options.batchSize).map(([path, viewed]) => ({ path, viewed }));
            for (const change of batch) {
                this.queue.delete(change.path);
                this.inFlight.add(change.path);
            }
            const result = await setViewed(this.run, this.pullRequest.id, batch);
            for (const change of batch) {
                this.inFlight.delete(change.path);
            }
            failed.push(...result.failed);
            this.onBatch(result);
        }
        this.onFlushEnd(failed);
    }
}
