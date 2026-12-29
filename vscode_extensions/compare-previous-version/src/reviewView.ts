/**
 * "ETL PR Review" view (its own Activity Bar container): lists the files changed in the branch, grouped
 * by pipeline channel or repository area, and opens each one as a diff against that version. The
 * "reviewed" checkboxes are synced with GitHub's "Viewed" state on the branch's pull request, when there is one.
 * When the main checkout is open and the repository has git worktrees, the list has one entry per checkout, scanned
 * when it is expanded. When a worktree is open, the list has only its files.
 */
import * as crypto from 'crypto';
import * as fs from 'fs';
import * as path from 'path';
import * as vscode from 'vscode';
import { changeLetter, needsReview, ReviewSection, reviewSections, statusOf } from './reviewGroups';
import { notebookLabel } from './notebooks';
import { NotebookView } from './notebookView';
import { resolveBase } from './reviewBase';
import { branchLabel, Checkout, isClean, listCheckouts } from './checkouts';
import {
    fetchReviewState,
    findPullRequest,
    ghRunner,
    MergedPullRequest,
    PullRequest,
    PullRequestLookup,
    reviewPaths,
    ReviewState,
    SetViewedResult,
    TargetChanges,
    ViewedState,
    ViewedSync,
} from './githubSync';
import {
    ALL_RULE_IDS,
    buildReport,
    Category,
    checkoutSignature,
    FileReport,
    gitRoot,
    readGitFile,
    ReviewReport,
} from './versionDiff';

const SCHEME = 'owid-version-diff';
// Addresses of the rows of files to review, which only this extension decorates (Git's own badges ignore them).
const CHANGE_SCHEME = 'owid-review-change';
const CHANGE_COLORS = {
    M: ['Updated', 'gitDecoration.modifiedResourceForeground'],
    A: ['New', 'gitDecoration.addedResourceForeground'],
    D: ['Deleted', 'gitDecoration.deletedResourceForeground'],
} as const;
const VIEW_ID = 'owidVersionDiff';
const REVIEWED_KEY = 'owidVersionDiff.reviewed';
const GITHUB_KEY = 'owidVersionDiff.github';
// How often the pull requests of all checkouts are looked up again, to notice the ones merged on GitHub.
const LOOKUP_INTERVAL_MS = 5 * 60 * 1000;
// How long to wait after a change in the repository before looking for what it changed in the view.
const CHECK_DELAY_MS = 1500;

// What this workspace knows about a pull request's Viewed state, kept between sessions.
interface GitHubRecord {
    prId: string;
    // The last GitHub state read or set for each file.
    seen: Record<string, ViewedState>;
    // Ticks and unticks that have not reached GitHub yet (failed, or made while the state was being read).
    pending: Record<string, boolean>;
}

interface GroupNode {
    kind: 'group';
    review: CheckoutReview;
    parent?: GroupNode;
    name: string;
    expanded: boolean;
    children?: (GroupNode | FileNode)[];
    files: FileNode[]; // All descendants, in tree order, for checkboxes and navigation.
}

interface FileNode {
    kind: 'file';
    file: FileReport;
    parent: GroupNode;
}

function sectionNode(review: CheckoutReview, { section, expanded, files, groups }: ReviewSection): GroupNode {
    const node: GroupNode = { kind: 'group', review, name: section, expanded, files: [] };
    const direct: FileNode[] = files.map((file) => ({ kind: 'file', file, parent: node }));
    const closed = groups.map(({ status, files }) => {
        const group: GroupNode = { kind: 'group', review, parent: node, name: status, expanded: false, files: [] };
        group.files = files.map((file) => ({ kind: 'file', file, parent: group }));
        return group;
    });
    node.children = [...direct, ...closed];
    node.files = [...direct, ...closed.flatMap((group) => group.files)];
    return node;
}

// A line of text under a checkout that has no files to show.
interface InfoNode {
    kind: 'info';
    text: string;
    review: CheckoutReview;
}

type Node = CheckoutReview | GroupNode | FileNode | InfoNode;

function config() {
    const settings = vscode.workspace.getConfiguration('owidVersionDiff');
    return {
        baseRef: settings.get<string>('baseRef', 'origin/master'),
        rules: settings.get<string[]>('noiseRules', ALL_RULE_IDS),
        githubSync: settings.get<boolean>('githubSync', true),
        ghPath: settings.get<string>('ghPath', 'gh'),
    };
}

/** The gh executable: the configured one, or Homebrew's when "gh" is not on the PATH of VS Code. */
function resolveGh(configured: string): string {
    if (configured !== 'gh') {
        return configured;
    }
    const onPath = (process.env.PATH ?? '').split(path.delimiter).some((dir) => fs.existsSync(path.join(dir, 'gh')));
    if (onPath) {
        return 'gh';
    }
    return ['/opt/homebrew/bin/gh', '/usr/local/bin/gh'].find((candidate) => fs.existsSync(candidate)) ?? 'gh';
}

/**
 * The checkouts to list, the open folder's first and then the other ones by name: all of them when the main checkout
 * is open, and only the open one when it is a worktree, since a window opened on a worktree is for the work in it.
 */
function shownCheckouts(folder: string): { openRoot: string; checkouts: Checkout[] } {
    const openRoot = gitRoot(folder);
    const checkouts = listCheckouts(folder);
    const openWorktree = checkouts.find((checkout) => checkout.root === openRoot && !checkout.isMain);
    return {
        openRoot,
        checkouts: (openWorktree ? [openWorktree] : checkouts).sort(
            (a, b) =>
                Number(b.root === openRoot) - Number(a.root === openRoot) ||
                path.basename(a.root).localeCompare(path.basename(b.root))
        ),
    };
}

/** One checkout (the open folder's, or a worktree): its changed files and their reviewed state. */
class CheckoutReview {
    readonly kind = 'checkout';
    report: ReviewReport | null = null;
    groups: GroupNode[] = [];
    // The path of the file last opened, which outlives the rescans that rebuild the file nodes.
    lastOpenedPath: string | undefined;
    scanned = false;
    private error: string | undefined;
    private fingerprints = new Map<string, string>();
    // Local "reviewed" records (file path -> fingerprint of its content when it was ticked).
    private local: Record<string, string>;
    // GitHub sync.
    private generation = 0;
    private githubState: 'loading' | 'on' | 'off' = 'off';
    private githubReason = '';
    private pullRequest: PullRequest | undefined;
    private sync: ViewedSync | undefined;
    private readonly targetChanges = new TargetChanges();
    // Undefined if the optional file check failed.
    private changedPaths: ReadonlySet<string> | undefined = new Set();
    conflict?: string;
    private remote = new Map<string, ViewedState>();
    private lastWrite = new Map<string, number>();
    private record: GitHubRecord | undefined;
    // Files ticked here before GitHub knew about them, until the user says whether to send those ticks to GitHub.
    private undecided = new Set<string>();
    // Share one lookup across the label, base resolution and GitHub sync.
    private lookup: Promise<PullRequestLookup> | undefined;
    private lookupGeneration = 0;
    private lookupKey?: string;
    private scanning?: Promise<void>;
    private baseLabel?: string;
    // The merged pull request, when the checkout has no commit or change after it: nothing is left to review.
    merged: MergedPullRequest | undefined;
    // What the last scan depended on (see checkoutSignature).
    signature: string | undefined;

    constructor(
        private readonly context: vscode.ExtensionContext,
        public checkout: Checkout,
        // Suffix of the keys that store the reviewed state, so that each checkout keeps its own.
        private readonly storageSuffix: string,
        // Called when the files, their state or the summary change.
        private readonly changed: (review: CheckoutReview) => void,
        private readonly notifyGitHubOff: (reason: string) => void
    ) {
        this.local = { ...context.workspaceState.get<Record<string, string>>(REVIEWED_KEY + storageSuffix, {}) };
        this.record = context.workspaceState.get<GitHubRecord>(GITHUB_KEY + storageSuffix);
    }

    get name(): string {
        return path.basename(this.checkout.root);
    }

    /** Forget the last scan, so that the checkout is scanned again when its files are needed. */
    invalidate(): void {
        this.generation++;
        this.scanned = false;
        this.scanning = undefined;
        this.fingerprints.clear();
        this.changedPaths = new Set();
        this.report = null;
        this.groups = [];
        this.error = undefined;
    }

    /** Look up the checkout's pull request again, and whether it was merged with nothing after it. */
    lookUpPullRequest(): void {
        const settings = config();
        const generation = ++this.lookupGeneration;
        if (!settings.githubSync) {
            this.lookup = Promise.resolve({ reason: 'GitHub sync is turned off in the settings' });
            this.merged = undefined;
            this.conflict = undefined;
            return;
        }
        const { root, branch, head } = this.checkout;
        const lookup = findPullRequest(ghRunner(root, resolveGh(settings.ghPath)), branch ? undefined : head);
        this.lookup = lookup;
        void lookup.then(async (found) => {
            // A branch counts as merged only at the pull request's last commit; a detached HEAD at any of its commits.
            const atMergedCommit = found.merged !== undefined && (!branch || found.merged.headSha === head);
            const merged = atMergedCommit && (await isClean(root)) ? found.merged : undefined;
            if (generation !== this.lookupGeneration) {
                return;
            }
            const key = found.pr ? [found.pr.id, found.pr.baseRefOid, found.pr.headRefOid].join('/') : '';
            const baseChanged = this.lookupKey !== undefined && this.lookupKey !== key;
            this.lookupKey = key;
            if (baseChanged && (this.scanned || this.scanning)) {
                this.invalidate();
                this.changed(this);
            }
            // A scanned checkout whose open pull request appeared, changed or went away syncs with the new state (unless
            // a sync is being set up already, which reads this same lookup).
            const synced = this.githubState === 'on' ? this.pullRequest?.id : undefined;
            const loading = this.githubState === 'loading';
            if (found.pr?.id !== synced && !loading && !merged && this.scanned && this.groups.length > 0) {
                void this.loadGitHub(this.generation);
            }
            const conflict =
                found.pr?.mergeable === 'CONFLICTING'
                    ? `PR #${found.pr.number} has merge conflicts with ${found.pr.baseRefName} on GitHub.`
                    : undefined;
            if (merged?.number !== this.merged?.number || conflict !== this.conflict) {
                this.conflict = conflict;
                this.merged = merged;
                this.changed(this);
            }
        });
    }

    /** Drop the merged mark as soon as the checkout has a change, without waiting for the next pull request lookup. */
    recheckMerged(): void {
        if (!this.merged) {
            return;
        }
        const generation = this.lookupGeneration;
        void isClean(this.checkout.root).then((clean) => {
            if (clean || generation !== this.lookupGeneration || !this.merged) {
                return;
            }
            this.merged = undefined;
            this.invalidate();
            this.changed(this);
        });
    }

    scan(): Promise<void> {
        return this.scanning ??= this.scanCheckout();
    }

    private async scanCheckout(): Promise<void> {
        const generation = this.generation;
        const { baseRef, rules, githubSync, ghPath } = config();
        const root = this.checkout.root;
        try {
            const run = githubSync ? ghRunner(root, resolveGh(ghPath)) : undefined;
            const base = await resolveBase(root, baseRef, run, this.lookup);
            if (generation !== this.generation) {
                return;
            }
            if (this.merged) {
                // Scan again if the merged mark is dropped later.
                this.scanning = undefined;
                return;
            }
            this.scanned = true;
            this.baseLabel = base.label;
            this.report = buildReport(root, { baseRef: base.ref, rules });
            this.signature = this.report.signature;
        } catch (error) {
            if (generation !== this.generation) {
                return;
            }
            this.scanned = true;
            this.error = `Could not compare with ${baseRef}: ${errorMessage(error)}`;
            // Matches no fingerprint, so the next check scans it again (a failing scan fails fast).
            this.signature = 'scan failed';
            return;
        }
        this.groups = reviewSections(this.report.files).map((section) => sectionNode(this, section));
        if (this.groups.length > 0) {
            void this.loadGitHub(this.generation);
        } else {
            this.githubState = 'off';
        }
    }

    clearFingerprints(): void {
        this.fingerprints.clear();
    }

    /** The files to review, in the order of "next" and "previous". */
    filesToReview(): FileNode[] {
        if (this.merged) {
            return [];
        }
        return this.groups.flatMap((group) => group.files).filter(({ file }) => needsReview(file));
    }

    /** A short summary, shown next to the checkout's name. */
    shortSummary(): string {
        const parts = [branchLabel(this.checkout)];
        if (this.merged) {
            parts.push(`PR #${this.merged.number} merged`, 'nothing to review');
        } else if (this.report) {
            const files = this.filesToReview();
            const reviewed = files.filter(({ file }) => this.isReviewed(file)).length;
            parts.push(files.length > 0 ? `${reviewed} of ${files.length} reviewed` : 'no changes to review');
            if (this.githubState === 'on') {
                parts.push(`PR #${this.pullRequest!.number}`);
            }
        }
        return parts.join(' · ');
    }

    /** What the scan found, or undefined before it. */
    summary(): string | undefined {
        const summary = this.scanSummary();
        return this.conflict ? [`⛔ ${this.conflict}`, summary].filter(Boolean).join('\n') : summary;
    }

    private scanSummary(): string | undefined {
        if (this.merged) {
            return (
                `PR #${this.merged.number} was merged and this checkout has nothing after it, so there is nothing ` +
                'left to review here. Its worktree can be removed.'
            );
        }
        if (!this.report) {
            return this.error ?? (this.scanning ? 'Checking the comparison base…' : undefined);
        }
        if (this.report.files.length === 0) {
            return `No changes since ${this.baseLabel}.`;
        }
        const count = (category: Category) =>
            this.report!.files.filter((file) => !file.warning && file.category === category).length;
        const queue = this.filesToReview();
        const reviewed = queue.filter(({ file }) => this.isReviewed(file)).length;
        const pending = Object.keys(this.record?.pending ?? {}).length;
        const github =
            this.githubState === 'loading'
                ? 'Reading the Viewed state from GitHub...'
                : this.githubState === 'on'
                  ? `Checkboxes are synced with "Viewed" on PR #${this.pullRequest!.number}` +
                    (pending > 0 ? ` (${plural(pending, 'change')} not on GitHub yet).` : '.')
                  : `Checkboxes are kept only in VS Code: ${this.githubReason}.`;
        const totals = [queue.length ? `${reviewed} of ${queue.length} reviewed` : 'No files need review'];
        const trivial = count('noiseOnly');
        const unchanged = count('identical');
        if (trivial) {
            totals.push(`${trivial} trivial`);
        }
        if (unchanged) {
            totals.push(`${unchanged} unchanged`);
        }
        const note = this.changedPaths ? '' : ' Could not check for overlapping files on the target branch.';
        return `${totals.join(' · ')}. Base: ${this.baseLabel}. ${github}${note}`;
    }

    // GitHub sync.

    private async loadGitHub(generation: number): Promise<void> {
        const settings = config();
        if (!settings.githubSync) {
            this.setGitHubOff('GitHub sync is turned off in the settings', false);
            return;
        }
        this.githubState = 'loading';
        const run = ghRunner(this.report!.root, resolveGh(settings.ghPath));
        if (!this.lookup) {
            this.lookUpPullRequest();
        }
        const found = await this.lookup!;
        if (generation !== this.generation) {
            return;
        }
        if (!found.pr) {
            // A merged pull request is shown next to the checkout's name instead.
            this.setGitHubOff(found.reason!, found.merged === undefined);
            return;
        }
        const pr = found.pr;
        const startedAt = Date.now();
        let reviewState: ReviewState;
        try {
            reviewState = await fetchReviewState(run, pr.id);
        } catch (error) {
            if (generation === this.generation) {
                this.setGitHubOff(`could not read the Viewed state from GitHub (${errorMessage(error)})`, true);
            }
            return;
        }
        if (generation !== this.generation || !this.report) {
            return;
        }

        const { states } = reviewState;
        // Keep what this session sent to GitHub after the read started, since the read may not include it.
        const samePullRequest = this.pullRequest?.id === pr.id;
        if (samePullRequest) {
            for (const [filePath, time] of this.lastWrite) {
                const known = this.remote.get(filePath);
                if (time > startedAt && known !== undefined) {
                    states.set(filePath, known);
                }
            }
        } else {
            this.sync = new ViewedSync(
                run,
                pr,
                (result) => this.onBatch(pr, result),
                (failed) => this.onFlushEnd(pr, failed),
                (work) =>
                    Promise.resolve(
                        vscode.window.withProgress(
                            { location: vscode.ProgressLocation.Window, title: 'Syncing "Viewed" with GitHub' },
                            work
                        )
                    )
            );
            this.lastWrite.clear();
        }
        this.pullRequest = pr;
        this.remote = states;
        const record: GitHubRecord =
            this.record?.prId === pr.id ? this.record : { prId: pr.id, seen: {}, pending: {} };
        this.record = record;

        this.undecided.clear();
        for (const file of this.report.files) {
            const paths = reviewPaths(file, states);
            for (const p of reviewPaths(file)) {
                if (!paths.includes(p)) {
                    delete record.pending[p];
                }
            }
            if (!paths.length) {
                continue;
            }
            let wasViewed = true;
            let hasPending = false;
            for (const p of paths) {
                const state = states.get(p)!;
                wasViewed &&= record.seen[p] === 'VIEWED';
                const pending = record.pending[p];
                if (pending !== undefined && (state === 'VIEWED') !== pending) {
                    hasPending = true;
                    this.sync!.enqueue(p, pending);
                } else {
                    delete record.pending[p];
                    record.seen[p] = state;
                }
            }
            const viewed = paths.every((p) => record.pending[p] ?? states.get(p) === 'VIEWED');
            if (!viewed && !wasViewed && !hasPending && this.isLocallyReviewed(file)) {
                this.undecided.add(file.path);
                continue;
            }
            this.setLocal(file, viewed);
        }
        this.githubState = 'on';
        await this.persist();
        this.changed(this);
        if (this.undecided.size > 0) {
            void this.askAboutUndecided(generation, pr);
        }

        // The review and its checkboxes are ready before the optional overlap check starts.
        if (settings.baseRef === 'origin/master' && generation === this.generation) {
            const paths = await this.targetChanges.check(run, pr, this.report, reviewState).catch(() => undefined);
            if (generation === this.generation && (!paths || paths.size)) {
                this.changedPaths = paths;
                this.changed(this);
            }
        }
    }

    /** Carry the most important file warning up to groups that start collapsed. */
    markOverlap(item: vscode.TreeItem, files: FileNode[]): void {
        const changed = this.changedPaths;
        if (!changed?.size) {
            return;
        }
        const target = this.pullRequest!.baseRefName;
        const direct = files.find(({ file }) => changed.has(file.path));
        const previous = files.find(({ file }) => file.previousPath && changed.has(file.previousPath));
        if (direct) {
            item.iconPath = new vscode.ThemeIcon('warning', new vscode.ThemeColor('editorWarning.foreground'));
            const subject = files.length > 1 ? direct.file.path : 'This file';
            item.tooltip += `\n${subject} changed on ${target}. Review the latest changes before merging.`;
        } else if (previous) {
            item.iconPath = new vscode.ThemeIcon('question');
            const subject = files.length > 1 ? previous.file.previousPath : 'The previous version';
            item.tooltip += `\n${subject} changed on ${target}. Check whether to carry those edits forward.`;
        }
    }

    private setGitHubOff(reason: string, notify: boolean): void {
        this.githubState = 'off';
        this.githubReason = reason;
        this.changed(this);
        if (notify) {
            this.notifyGitHubOff(reason);
        }
    }

    private async askAboutUndecided(generation: number, pr: PullRequest): Promise<void> {
        const mark = 'Mark them as viewed on GitHub';
        const untick = 'Untick them here';
        const choice = await vscode.window.showInformationMessage(
            `${plural(this.undecided.size, 'file')} ticked as reviewed in VS Code ${this.undecided.size === 1 ? 'is' : 'are'} ` +
                `not marked as viewed on PR #${pr.number}.`,
            mark,
            untick
        );
        if (generation !== this.generation || !choice || !this.report || !this.record) {
            return;
        }
        for (const filePath of this.undecided) {
            const file = this.report.files.find((candidate) => candidate.path === filePath);
            if (!file) {
                continue;
            }
            if (choice === mark) {
                this.syncReviewed(file, true);
            } else {
                this.setLocal(file, false);
            }
        }
        this.undecided.clear();
        await this.persist();
        this.changed(this);
    }

    private onBatch(pr: PullRequest, result: SetViewedResult): void {
        if (this.pullRequest?.id !== pr.id || !this.record) {
            return;
        }
        const now = Date.now();
        for (const { path: filePath, viewed } of result.succeeded) {
            const state: ViewedState = viewed ? 'VIEWED' : 'UNVIEWED';
            this.remote.set(filePath, state);
            this.lastWrite.set(filePath, now);
            this.record.seen[filePath] = state;
            if (this.record.pending[filePath] === viewed) {
                delete this.record.pending[filePath];
            }
        }
        void this.persist();
        this.changed(this);
    }

    private onFlushEnd(pr: PullRequest, failed: SetViewedResult['failed']): void {
        if (failed.length === 0 || this.pullRequest?.id !== pr.id) {
            return;
        }
        const retry = 'Retry now';
        void vscode.window
            .showWarningMessage(
                `Could not update "Viewed" on GitHub for ${plural(failed.length, 'file')} (${failed[0].message}). ` +
                    'They keep their state here, and are sent again at the next refresh.',
                retry
            )
            .then((choice) => {
                if (choice === retry && this.record && this.pullRequest?.id === pr.id) {
                    for (const { path: filePath } of failed) {
                        const pending = this.record.pending[filePath];
                        if (pending !== undefined) {
                            this.sync!.enqueue(filePath, pending);
                        }
                    }
                    void this.sync!.flushNow();
                }
            });
    }

    private async persist(): Promise<void> {
        await this.context.workspaceState.update(REVIEWED_KEY + this.storageSuffix, this.local);
        await this.context.workspaceState.update(GITHUB_KEY + this.storageSuffix, this.record);
    }

    // Reviewed state. Locally, a file stays reviewed until its content (or its previous version's) changes. For a file
    // of the pull request, GitHub's Viewed state wins once it has been read (see the README).

    private fingerprint(file: FileReport): string {
        const cached = this.fingerprints.get(file.path);
        if (cached !== undefined) {
            return cached;
        }
        const root = this.report!.root;
        const read = (relativePath: string) => {
            const absolutePath = path.join(root, relativePath);
            return fs.existsSync(absolutePath) ? fs.readFileSync(absolutePath) : Buffer.alloc(0);
        };
        const hash = crypto.createHash('sha1');
        if (file.category !== 'missingInNew') {
            hash.update(read(file.path));
        }
        hash.update('\0');
        if (file.previousBlob) {
            hash.update(file.previousBlob);
        } else if (file.gitStatus && file.gitStatus !== 'A') {
            hash.update(readGitFile(root, this.report!.mergeBase, file.path));
        }
        const fingerprint = hash.digest('hex');
        this.fingerprints.set(file.path, fingerprint);
        return fingerprint;
    }

    private isLocallyReviewed(file: FileReport): boolean {
        const stored = this.local[file.path];
        return stored !== undefined && stored === this.fingerprint(file);
    }

    private setLocal(file: FileReport, reviewed: boolean): void {
        if (reviewed) {
            this.local[file.path] = this.fingerprint(file);
        } else {
            delete this.local[file.path];
        }
    }

    isReviewed(file: FileReport): boolean {
        const paths = reviewPaths(file, this.remote);
        if (this.githubState === 'on' && paths.length && !this.undecided.has(file.path)) {
            return paths.every((p) => this.record?.pending[p] ?? this.remote.get(p) === 'VIEWED');
        }
        return this.isLocallyReviewed(file);
    }

    private syncReviewed(file: FileReport, reviewed: boolean): void {
        if (!this.record) {
            return;
        }
        if (this.githubState === 'loading') {
            for (const p of reviewPaths(file)) {
                this.record.pending[p] = reviewed;
            }
        } else if (this.githubState === 'on' && this.sync) {
            for (const p of reviewPaths(file, this.remote)) {
                const remote = this.remote.get(p)!;
                if ((remote === 'VIEWED') === reviewed && !this.sync.isBusyWith(p)) {
                    delete this.record.pending[p];
                    this.record.seen[p] = remote;
                } else {
                    this.record.pending[p] = reviewed;
                    this.sync.enqueue(p, reviewed);
                }
            }
        }
    }

    async setReviewed(nodes: FileNode[], reviewed: boolean): Promise<void> {
        for (const { file } of nodes) {
            this.setLocal(file, reviewed);
            this.undecided.delete(file.path);
            this.syncReviewed(file, reviewed);
        }
        await this.persist();
        this.changed(this);
    }
}

/** The view: the files of the open folder, or one entry per checkout when it is the main one and there are worktrees. */
class ReviewTree implements vscode.TreeDataProvider<Node>, vscode.TextDocumentContentProvider {
    view: vscode.TreeView<Node> | undefined;
    private readonly notebooks: NotebookView;
    // The open folder's checkout first, then the other ones by name.
    private reviews: CheckoutReview[] = [];
    private listed = false;
    private error: string | undefined;
    private lastReview: CheckoutReview | undefined;
    private notifiedOff = false;
    // When the pull requests of all checkouts were last looked up.
    private lastLookup = 0;
    private readonly treeChanged = new vscode.EventEmitter<Node | undefined>();
    readonly onDidChangeTreeData = this.treeChanged.event;

    constructor(private readonly context: vscode.ExtensionContext) {
        this.notebooks = new NotebookView(context);
    }

    // With a single checkout, its files are listed directly.
    private get flat(): boolean {
        return this.reviews.length === 1;
    }

    private checking = false;
    private checkAgain = false;

    refresh(): void {
        this.listReviews();
        this.treeChanged.fire(undefined);
    }

    /** List the checkouts again, and forget their scans. Each one is scanned again when VS Code asks for its files. */
    private listReviews(): void {
        this.listed = true;
        this.error = undefined;
        const known = new Map(this.reviews.map((review) => [review.checkout.root, review]));
        this.reviews = [];
        const folder = vscode.workspace.workspaceFolders?.[0]?.uri.fsPath;
        if (!folder) {
            this.error = 'Open the ETL repository to compare its changes with previous versions.';
        } else {
            try {
                const { openRoot, checkouts } = shownCheckouts(folder);
                this.reviews = checkouts.map((checkout) => {
                    const review =
                        known.get(checkout.root) ??
                        new CheckoutReview(
                            this.context,
                            checkout,
                            checkout.root === openRoot ? '' : `:${checkout.root}`,
                            (changed) => this.reviewChanged(changed),
                            (reason) => this.notifyGitHubOff(reason)
                        );
                    review.checkout = checkout;
                    review.invalidate();
                    review.lookUpPullRequest();
                    return review;
                });
                this.lastLookup = Date.now();
            } catch (error) {
                this.error = `Could not list the checkouts of ${folder}: ${errorMessage(error)}`;
            }
        }
        this.updateMessage();
    }

    /**
     * Rescan what changed since the last look, as a commit, a pull, a switched branch or an edit made outside VS Code
     * does: the list of worktrees, and each checkout whose HEAD, base or changed files moved. Pull requests are looked
     * up again at most every few minutes, to notice the ones merged on GitHub.
     */
    async checkForChanges(): Promise<void> {
        // One check at a time; a request made during a check runs once it ends.
        if (this.checking) {
            this.checkAgain = true;
            return;
        }
        this.checking = true;
        try {
            await this.findChanges();
        } finally {
            this.checking = false;
        }
        if (this.checkAgain) {
            this.checkAgain = false;
            await this.checkForChanges();
        }
    }

    private async findChanges(): Promise<void> {
        const folder = vscode.workspace.workspaceFolders?.[0]?.uri.fsPath;
        if (!this.listed || !this.view?.visible || !folder) {
            return;
        }
        let checkouts: Checkout[];
        try {
            checkouts = shownCheckouts(folder).checkouts;
        } catch {
            return;
        }
        const roots = (list: { root: string }[]) => list.map(({ root }) => root).join('\n');
        if (roots(checkouts) !== roots(this.reviews.map(({ checkout }) => checkout))) {
            this.refresh();
            return;
        }
        const { baseRef } = config();
        const lookUpAll = Date.now() - this.lastLookup > LOOKUP_INTERVAL_MS;
        if (lookUpAll) {
            this.lastLookup = Date.now();
        }
        const changed: CheckoutReview[] = [];
        const comparisons: Promise<void>[] = [];
        for (const [index, review] of this.reviews.entries()) {
            const checkout = checkouts[index];
            const moved = checkout.head !== review.checkout.head || checkout.branch !== review.checkout.branch;
            review.checkout = checkout;
            if (moved) {
                review.invalidate();
                changed.push(review);
            } else if (review.scanned && review.signature) {
                const before = review.signature;
                comparisons.push(
                    checkoutSignature(checkout.root, review.report?.baseRef ?? baseRef).then((now) => {
                        // Skip a checkout scanned again meanwhile: its new scan is already up to date.
                        if (now !== before && review.signature === before && review.scanned && this.reviews.includes(review)) {
                            review.invalidate();
                            changed.push(review);
                        }
                    })
                );
            }
            if (moved || lookUpAll) {
                review.lookUpPullRequest();
            } else {
                // A merged checkout is never scanned, so the signature above does not see a new edit or file in it.
                review.recheckMerged();
            }
        }
        await Promise.all(comparisons);
        if (changed.length > 0) {
            this.updateMessage();
            if (this.flat) {
                this.treeChanged.fire(undefined);
            } else {
                changed.forEach((review) => this.treeChanged.fire(review));
            }
        }
    }

    private reviewChanged(review: CheckoutReview): void {
        if (!this.reviews.includes(review)) {
            return;
        }
        this.updateMessage();
        this.treeChanged.fire(this.flat ? undefined : review);
    }

    private updateMessage(): void {
        if (this.view) {
            this.view.message = this.error ?? (this.flat ? this.reviews[0].summary() : undefined);
        }
    }

    private notifyGitHubOff(reason: string): void {
        // With several checkouts, most have no pull request to sync with: the tooltip of each says so.
        if (this.flat && !this.notifiedOff) {
            this.notifiedOff = true;
            vscode.window.showInformationMessage(`Reviewed checkboxes are kept only in VS Code: ${reason}.`);
        }
    }

    fileSaved(): void {
        this.reviews.forEach((review) => review.clearFingerprints());
        this.treeChanged.fire(undefined);
    }

    // Tree.

    async getChildren(node?: Node): Promise<Node[]> {
        if (!node) {
            if (!this.listed) {
                this.listReviews();
            }
            return this.flat ? this.childrenOf(this.reviews[0]) : this.reviews;
        }
        switch (node.kind) {
            case 'checkout':
                return this.childrenOf(node);
            case 'group':
                return node.children ?? node.files;
            default:
                return [];
        }
    }

    private async childrenOf(review: CheckoutReview): Promise<Node[]> {
        if (review.merged) {
            // The view's message says so when the checkout's files are listed directly.
            return this.flat ? [] : [{ kind: 'info', text: review.summary() ?? '', review }];
        }
        if (!review.scanned) {
            await review.scan();
            // The summary changes with the scan, and VS Code already asked for it.
            setImmediate(() => this.reviewChanged(review));
        }
        if (review.groups.length > 0 || this.flat) {
            return review.groups;
        }
        return [{ kind: 'info', text: review.summary() ?? '', review }];
    }

    getParent(node: Node): Node | undefined {
        switch (node.kind) {
            case 'checkout':
                return undefined;
            case 'file':
                return node.parent;
            case 'group':
                return node.parent ?? (this.flat ? undefined : node.review);
            default:
                return this.flat ? undefined : node.review;
        }
    }

    getTreeItem(node: Node): vscode.TreeItem {
        if (node.kind === 'checkout') {
            const isOpenFolder = node === this.reviews[0];
            const item = new vscode.TreeItem(
                node.name,
                isOpenFolder ? vscode.TreeItemCollapsibleState.Expanded : vscode.TreeItemCollapsibleState.Collapsed
            );
            item.id = node.checkout.root;
            item.iconPath = node.conflict
                ? new vscode.ThemeIcon('error', new vscode.ThemeColor('errorForeground'))
                : new vscode.ThemeIcon(node.merged ? 'git-merge' : isOpenFolder ? 'repo' : 'git-branch');
            item.description = node.shortSummary();
            item.tooltip = [node.checkout.root, `Branch: ${branchLabel(node.checkout)}`, node.summary()]
                .filter((line) => line !== undefined)
                .join('\n');
            item.contextValue = 'checkout';
            return item;
        }
        if (node.kind === 'info') {
            const item = new vscode.TreeItem(node.text);
            item.tooltip = node.text;
            return item;
        }
        if (node.kind === 'group') {
            const item = new vscode.TreeItem(
                node.name,
                node.expanded ? vscode.TreeItemCollapsibleState.Expanded : vscode.TreeItemCollapsibleState.Collapsed
            );
            const total = node.files.length;
            const reviewed = node.files.filter((child) => node.review.isReviewed(child.file)).length;
            const all = reviewed === total;
            const progress = reviewed ? `${reviewed}/${total} reviewed` : total;
            const labels = node.parent ? [node.parent.name, node.name] : [node.name];
            item.id = JSON.stringify([node.review.checkout.root, ...labels]);
            item.description = `(${progress})`;
            item.tooltip = `${labels.join(' · ')} · ${reviewed} of ${total} reviewed`;
            if (!node.expanded) {
                node.review.markOverlap(item, node.files);
            }
            item.contextValue = 'reviewGroup';
            item.checkboxState = {
                state: all ? vscode.TreeItemCheckboxState.Checked : vscode.TreeItemCheckboxState.Unchecked,
                tooltip: all ? 'Untick all files of this group' : 'Tick all files of this group as reviewed',
            };
            return item;
        }

        const { file } = node;
        const { review } = node.parent;
        const item = new vscode.TreeItem(path.basename(file.path));
        item.description = file.warning;
        item.tooltip = tooltip(file);
        const letter = changeLetter(file);
        if (letter) {
            // The letter and color come from the decoration provider below. An empty icon keeps the file-type icon away.
            item.resourceUri = vscode.Uri.from({
                scheme: CHANGE_SCHEME,
                path: path.posix.join(review.checkout.root, file.path),
                query: letter,
            });
            item.iconPath = new vscode.ThemeIcon('blank');
        }
        review.markOverlap(item, [node]);
        item.contextValue = `file-${file.category}`;
        item.command = { command: 'owidVersionDiff.openDiff', title: 'Open Diff', arguments: [node] };
        item.checkboxState = review.isReviewed(file)
            ? vscode.TreeItemCheckboxState.Checked
            : vscode.TreeItemCheckboxState.Unchecked;
        return item;
    }

    // Content of the left side of the diffs.

    provideTextDocumentContent(uri: vscode.Uri): string {
        const query = decodeQuery(uri.query);
        switch (query.kind) {
            case 'git':
                return readGitFile(query.root, query.ref, query.path);
            default:
                return '';
        }
    }

    // Opening files.

    async open(node: FileNode): Promise<void> {
        const { file } = node;
        const { review } = node.parent;
        const report = review.report;
        if (!report) {
            return;
        }
        const absolutePath = path.join(report.root, file.path);
        const name = path.basename(file.path);
        review.lastOpenedPath = file.path;
        this.lastReview = review;

        if (/\.ipynb$/i.test(file.path)) {
            return this.notebooks.open(report, file, new Set(config().rules));
        }
        if (file.category === 'missingInNew') {
            await vscode.commands.executeCommand('vscode.open', gitUri(report.root, report.mergeBase, file.path));
            return;
        }
        if (file.category === 'noPrevious') {
            await vscode.commands.executeCommand('vscode.open', vscode.Uri.file(absolutePath));
            return;
        }
        if (!file.previousPath) {
            const left = file.gitStatus === 'A'
                ? vscode.Uri.from({ scheme: SCHEME, path: absolutePath, query: encodeQuery({ kind: 'empty' }) })
                : gitUri(report.root, report.mergeBase, file.path);
            const right = fs.existsSync(absolutePath)
                ? vscode.Uri.file(absolutePath)
                : vscode.Uri.from({ scheme: SCHEME, path: absolutePath, query: encodeQuery({ kind: 'empty' }) });
            const title = `${name}: ${report.mergeBase.slice(0, 10)} ↔ working tree`;
            await vscode.commands.executeCommand('vscode.diff', left, right, title);
            return;
        }

        const left = gitUri(report.root, report.mergeBase, file.previousPath);
        const suffix = file.category === 'noiseOnly' ? ' (trivial changes)' : '';
        const title = `${name}: ${file.previousVersion} ↔ ${file.currentVersion}${suffix}`;
        await vscode.commands.executeCommand('vscode.diff', left, vscode.Uri.file(absolutePath), title);
    }

    async step(direction: 1 | -1): Promise<void> {
        const review = this.currentReview();
        if (!review) {
            vscode.window.showInformationMessage(this.error ?? 'No changed files to review.');
            return;
        }
        if (!review.scanned) {
            await review.scan();
            this.reviewChanged(review);
        }
        const nodes = review.filesToReview();
        if (nodes.length === 0) {
            const hint = this.flat ? '' : ' Select another checkout in the ETL PR Review view to step through its files.';
            vscode.window.showInformationMessage(`No changed files to review in ${review.name}.${hint}`);
            return;
        }
        const current = nodes.findIndex((node) => node.file.path === review.lastOpenedPath);
        const next = current < 0 ? (direction === 1 ? 0 : nodes.length - 1) : (current + direction + nodes.length) % nodes.length;
        await this.view?.reveal(nodes[next], { select: true, focus: false });
        await this.open(nodes[next]);
    }

    /** The checkout that "next" and "previous" step through: the selected one, the last one used, or the open folder. */
    private currentReview(): CheckoutReview | undefined {
        if (!this.listed) {
            this.listReviews();
        }
        const selected = this.view?.selection[0];
        const ofSelection =
            selected?.kind === 'checkout' ? selected : selected?.kind === 'file' ? selected.parent.review : selected?.review;
        return [ofSelection, this.lastReview].find((review) => review && this.reviews.includes(review)) ?? this.reviews[0];
    }
}

export function gitUri(root: string, ref: string, file: string): vscode.Uri {
    return vscode.Uri.from({
        scheme: SCHEME,
        path: vscode.Uri.file(path.join(root, file)).path,
        query: encodeQuery({ kind: 'git', root, ref, path: file }),
    });
}

export async function shortcutBase(root: string) {
    const { githubSync, ghPath, baseRef } = config();
    return resolveBase(root, baseRef, githubSync ? ghRunner(root, resolveGh(ghPath)) : undefined);
}

// The query of the virtual documents, in base64url so that it survives any URI encoding and decoding.
function encodeQuery(query: Record<string, string>): string {
    return Buffer.from(JSON.stringify(query)).toString('base64url');
}

function decodeQuery(query: string): Record<string, string> {
    return JSON.parse(Buffer.from(query, 'base64url').toString('utf8'));
}

function tooltip(file: FileReport): string {
    const lines = [file.path, statusOf(file)];
    if (file.warning) {
        lines.push(file.warning);
    }
    if (file.previousPath) {
        lines.push(`Previous version: ${file.previousPath}`);
    }
    if (file.notebook) {
        lines.push(notebookLabel(file.notebook));
    } else if (file.hunks) {
        lines.push(`+${file.added} −${file.removed} · ${file.noiseLines} date and hash lines`);
    }
    if (file.category === 'missingInNew') {
        lines.push(`This file is in version ${file.previousVersion} but not in ${file.currentVersion}.`);
    }
    if (file.newerPath) {
        lines.push(`Newer version: ${file.newerPath}`);
    }
    return lines.join('\n');
}

export function registerReviewView(context: vscode.ExtensionContext): void {
    const tree = new ReviewTree(context);
    const view = vscode.window.createTreeView(VIEW_ID, {
        treeDataProvider: tree,
        showCollapseAll: true,
        // Group checkboxes tick their files here, and are ticked when all their files are.
        manageCheckboxStateManually: true,
    });
    tree.view = view;

    // Rescan what a commit, a pull or a switched branch changed, a moment after git's own view of a checkout changes.
    let timer: NodeJS.Timeout | undefined;
    const checkSoon = () => {
        clearTimeout(timer);
        timer = setTimeout(() => void tree.checkForChanges(), CHECK_DELAY_MS);
    };
    void watchGit(context, checkSoon);

    context.subscriptions.push(
        view,
        vscode.window.registerFileDecorationProvider({
            provideFileDecoration(uri) {
                if (uri.scheme !== CHANGE_SCHEME || !(uri.query in CHANGE_COLORS)) {
                    return undefined;
                }
                const [label, color] = CHANGE_COLORS[uri.query as keyof typeof CHANGE_COLORS];
                return new vscode.FileDecoration(uri.query, label, new vscode.ThemeColor(color));
            },
        }),
        vscode.workspace.registerTextDocumentContentProvider(SCHEME, tree),
        view.onDidChangeCheckboxState(async (event) => {
            for (const [node, state] of event.items) {
                const checked = state === vscode.TreeItemCheckboxState.Checked;
                if (node.kind === 'group') {
                    await node.review.setReviewed(node.files, checked);
                } else if (node.kind === 'file') {
                    await node.parent.review.setReviewed([node], checked);
                }
            }
        }),
        vscode.commands.registerCommand('owidVersionDiff.refresh', () => tree.refresh()),
        vscode.commands.registerCommand('owidVersionDiff.openDiff', (node: FileNode) => tree.open(node)),
        vscode.commands.registerCommand('owidVersionDiff.next', () => tree.step(1)),
        vscode.commands.registerCommand('owidVersionDiff.previous', () => tree.step(-1)),
        vscode.workspace.onDidChangeConfiguration((event) => {
            const rescan = ['baseRef', 'noiseRules', 'githubSync', 'ghPath'];
            if (rescan.some((name) => event.affectsConfiguration(`owidVersionDiff.${name}`))) {
                tree.refresh();
            }
        }),
        // An edited file changes its reviewed state.
        vscode.workspace.onDidSaveTextDocument(() => {
            tree.fileSaved();
            checkSoon();
        }),
        // Catch up with what changed while the view was hidden or VS Code was in the background.
        view.onDidChangeVisibility((event) => event.visible && checkSoon()),
        vscode.window.onDidChangeWindowState((state) => state.focused && checkSoon()),
        { dispose: () => clearTimeout(timer) }
    );
}

// The parts of the API of VS Code's built-in git extension used here.
interface GitRepository {
    state: { onDidChange: vscode.Event<void> };
}

interface GitApi {
    repositories: GitRepository[];
    onDidOpenRepository: vscode.Event<GitRepository>;
}

/** Call onChange whenever the built-in git extension sees a repository change (a commit, a checkout, a new file). */
async function watchGit(context: vscode.ExtensionContext, onChange: () => void): Promise<void> {
    const extension = vscode.extensions.getExtension<{ getAPI(version: 1): GitApi }>('vscode.git');
    if (!extension) {
        return;
    }
    try {
        const api = (await extension.activate()).getAPI(1);
        const watch = (repository: GitRepository) => context.subscriptions.push(repository.state.onDidChange(onChange));
        api.repositories.forEach(watch);
        context.subscriptions.push(api.onDidOpenRepository(watch));
    } catch {
        // Without the git extension (disabled), the view still catches up on focus, on save and with Refresh.
    }
}

function errorMessage(error: unknown): string {
    return error instanceof Error ? error.message : String(error);
}

function plural(count: number, noun: string): string {
    return `${count} ${noun}${count === 1 ? '' : 's'}`;
}
