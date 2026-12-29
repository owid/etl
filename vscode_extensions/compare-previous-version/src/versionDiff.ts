/**
 * Classify the files of a branch against their previous versions, without any VS Code dependency (so the same code
 * runs in the extension and in the command-line script).
 *
 * Compare dated additions with their last version at the merge base. For in-place edits, apply the
 * same trivial-change rules to snapshots and notebooks, keeping substantive edits in the review queue.
 */
import * as crypto from 'crypto';
import { execFile, execFileSync } from 'child_process';
import * as fs from 'fs';
import * as path from 'path';
import { compareNotebooks, NOTEBOOK_RULES, NotebookChanges } from './notebooks';
import { newerOnDisk, PreviousVersions, readOnlyGit, versionInPath } from './previousVersion';

export type Category =
    | 'meaningful'
    | 'noiseOnly'
    | 'identical'
    | 'noPrevious'
    | 'missingInNew'
    | 'superseded'
    | 'dag'
    | 'dagArchive'
    | 'other';

/** Group of a changed file that is not compared with a previous version (diffed against the base instead). */
function baseDiffCategory(relativePath: string): Category {
    if (relativePath.startsWith('dag/archive/')) {
        return 'dagArchive';
    }
    return relativePath.startsWith('dag/') ? 'dag' : 'other';
}

export interface NoiseRule {
    id: string;
    description: string;
}

export const NOISE_RULES: NoiseRule[] = [
    { id: 'dvc-outs', description: 'md5, size and nfiles values under "outs:" in a .dvc file.' },
    { id: 'dvc-date-accessed', description: 'The value of date_accessed in a .dvc file.' },
    { id: 'dvc-date-published', description: 'The value of date_published in a .dvc file.' },
    {
        id: 'dvc-citation-dates',
        description:
            'Years, and the date after "accessed", in the attribution or citation_full of a .dvc file, e.g. "(2025)" -> "(2026)", or "(Accessed on 21-August-2026)" -> "(Accessed on 11-November-2026)".',
    },
    ...NOTEBOOK_RULES,
];

export const ALL_RULE_IDS = NOISE_RULES.map((rule) => rule.id);

export interface FileReport {
    category: Category;
    notebook?: NotebookChanges;
    warning?: string;
    // Path relative to the repository root (the new file, or the old file for "missingInNew").
    path: string;
    previousPath?: string;
    // The old blob pins local review state even after the working copy of the old file disappears.
    previousBlob?: string;
    // A replacement may be listed on GitHub as two paths or as just one rename.
    replacesDeleted?: boolean;
    previousVersion?: string;
    currentVersion?: string;
    // For a deleted old copy, the latest newer copy still in the branch.
    newerPath?: string;
    // Git status letter for files without a previous version path.
    gitStatus?: string;
    // Meaningful hunks and lines (for "meaningful"), and lines whose only change is a date or hash change.
    hunks?: Hunk[];
    added?: number;
    removed?: number;
    noiseLines?: number;
    // The pairs of lines (old, new) that differ only in a date or hash.
    noisePairs?: [string, string][];
}

export interface Hunk {
    // 0-based start and length in the old and new files.
    oldStart: number;
    oldLines: string[];
    newStart: number;
    newLines: string[];
}

export interface ReviewReport {
    root: string;
    baseRef: string;
    mergeBase: string;
    // What the scan depended on, to tell when it is out of date (see checkoutSignature).
    signature: string;
    files: FileReport[];
}

export interface ReviewOptions {
    baseRef?: string;
    rules?: string[];
}

function git(root: string, args: string[]): string {
    return execFileSync('git', args, {
        cwd: root,
        env: readOnlyGit,
        encoding: 'utf8',
        maxBuffer: 256 * 1024 * 1024,
        stdio: ['ignore', 'pipe', 'pipe'],
    });
}

export function mergeBaseOf(root: string, baseRef: string): string {
    return git(root, ['merge-base', baseRef, 'HEAD']).trim();
}

export function gitRoot(dir: string): string {
    return git(dir, ['rev-parse', '--show-toplevel']).trim();
}

function gitAsync(root: string, args: string[]): Promise<string> {
    return new Promise((resolve, reject) => {
        execFile('git', args, { cwd: root, env: readOnlyGit, encoding: 'utf8', maxBuffer: 256 * 1024 * 1024 }, (error, stdout) =>
            error ? reject(error) : resolve(stdout)
        );
    });
}

/** Files changed on the PR target since the branch split, when both commits are available locally. */
export async function changedOnTarget(root: string, mergeBase: string, target: string): Promise<Set<string>> {
    const names = await gitAsync(root, ['diff', '--name-only', '--no-renames', '-z', mergeBase, target, '--']);
    return new Set(names.split('\0').filter(Boolean));
}

// The git commands that list the files changed in the working tree since the merge base: tracked and untracked.
const CHANGED_ARGS = (mergeBase: string) => ['diff', '-z', '--name-status', '--no-renames', mergeBase, '--'];
const UNTRACKED_ARGS = ['ls-files', '-z', '--others', '--exclude-standard'];

/** Parse the output of the two commands above. */
function parseChangedFiles(changed: string, untracked: string): { status: string; path: string }[] {
    const fields = changed.split('\0');
    const files = [];
    for (let i = 0; i + 1 < fields.length; i += 2) {
        files.push({ status: fields[i][0], path: fields[i + 1] });
    }
    for (const file of untracked.split('\0').filter(Boolean)) {
        files.push({ status: 'A', path: file });
    }
    return files;
}

/** Files changed in the working tree (including uncommitted and untracked files) since the merge base with baseRef. */
export function listChangedFiles(root: string, mergeBase: string): { status: string; path: string }[] {
    return parseChangedFiles(git(root, CHANGED_ARGS(mergeBase)), git(root, UNTRACKED_ARGS));
}

/**
 * A fingerprint of what a scan of a checkout depends on: its HEAD and the base (the output of "git rev-parse HEAD
 * <base>"), and the changed files with their size and modification time. When it changes, the scan is out of date.
 */
function signatureOf(heads: string, files: { status: string; path: string }[], stats: (fs.Stats | undefined)[]): string {
    const hash = crypto.createHash('sha1');
    hash.update(heads);
    files.forEach(({ status, path: relativePath }, index) =>
        hash.update(`${status}\t${relativePath}\t${stats[index]?.size ?? -1}\t${stats[index]?.mtimeMs ?? -1}\n`)
    );
    return hash.digest('hex');
}

/**
 * The checkout's fingerprint now, to compare with the one its last scan recorded (ReviewReport.signature).
 * Asynchronous, so that checking many checkouts (listing untracked files takes a fraction of a second in each) runs in
 * parallel and never blocks VS Code.
 */
export async function checkoutSignature(root: string, baseRef: string): Promise<string> {
    try {
        const [heads, mergeBase] = await Promise.all([
            gitAsync(root, ['rev-parse', 'HEAD', baseRef]),
            gitAsync(root, ['merge-base', baseRef, 'HEAD']),
        ]);
        const [changed, untracked] = await Promise.all([
            gitAsync(root, CHANGED_ARGS(mergeBase.trim())),
            gitAsync(root, UNTRACKED_ARGS),
        ]);
        const files = parseChangedFiles(changed, untracked);
        const stats = await Promise.all(
            files.map((file) => fs.promises.stat(path.join(root, file.path)).catch(() => undefined))
        );
        return signatureOf(heads, files, stats);
    } catch (error) {
        // Never equal to a scan's fingerprint, so the checkout is scanned again and the scan shows the failure.
        return `failed: ${error}`;
    }
}

export function readGitFile(root: string, ref: string, relativePath: string): string {
    return git(root, ['show', `${ref}:${relativePath}`]);
}

export function splitLines(text: string): string[] {
    return text.split(/\r?\n/);
}

// A date right after "accessed" (as in "Accessed on 11-November-2026", "accessed November 11, 2026" or "accessed
// 2026-11-11"); any other text after "accessed" is left alone.
const ACCESS_DATE =
    /(\b[Aa]ccessed(?: on)?:?\s*)(\d{1,2}[- ][A-Za-z]+[- ,]*\d{4}|[A-Za-z]+\.? \d{1,2},? \d{4}|\d{4}-\d{2}-\d{2}|\d{1,2}\/\d{1,2}\/\d{4})/g;

/** Rewrite the date and hash parts of each line of a .dvc file, so that lines differing only in those become equal. */
export function normalizeLines(lines: string[], relativePath: string, rules: Set<string>): string[] {
    if (!relativePath.endsWith('.dvc')) {
        return lines;
    }
    const outsStart = lines.findIndex((line) => /^outs:\s*$/.test(line));
    // Indentation of the attribution or citation_full key whose block (or one-line value) is being read, if any.
    let citationIndent: number | null = null;

    return lines.map((line, index) => {
        let normalized = line;
        if (rules.has('dvc-outs') && outsStart >= 0 && index > outsStart) {
            normalized = normalized.replace(/^(\s*-?\s*)(md5|size|nfiles):\s*\S+\s*$/, '$1$2: <OUTS>');
        }
        if (rules.has('dvc-date-accessed')) {
            normalized = normalized.replace(/^(\s*)date_accessed:.*$/, '$1date_accessed: <DATE>');
        }
        if (rules.has('dvc-date-published')) {
            normalized = normalized.replace(/^(\s*)date_published:.*$/, '$1date_published: <DATE>');
        }
        if (rules.has('dvc-citation-dates')) {
            const indent = line.length - line.trimStart().length;
            const key = line.match(/^\s*(attribution|citation_full):/);
            if (key) {
                citationIndent = indent;
            } else if (citationIndent !== null && line.trim() !== '' && indent <= citationIndent) {
                citationIndent = null;
            }
            if (citationIndent !== null) {
                normalized = normalized
                    .replace(ACCESS_DATE, '$1<DATE>')
                    .replace(/(?<!\d)(1[89]|20)\d{2}(?!\d)/g, '<YEAR>');
            }
        }
        return normalized;
    });
}

/**
 * Myers diff on two sequences of integers. Returns the matched index pairs, or null if the sequences differ in more
 * than maxD places (to bound memory on very different files).
 */
function myersMatches(a: Int32Array, b: Int32Array, maxD: number): [number, number][] | null {
    const n = a.length;
    const m = b.length;
    const max = n + m;
    if (max === 0) {
        return [];
    }
    const offset = max + 1;
    const v = new Int32Array(2 * max + 3);
    const trace: Int32Array[] = [];
    let found = -1;
    for (let d = 0; d <= max && found < 0; d++) {
        if (d > maxD) {
            return null;
        }
        for (let k = -d; k <= d; k += 2) {
            let x: number;
            if (k === -d || (k !== d && v[offset + k - 1] < v[offset + k + 1])) {
                x = v[offset + k + 1];
            } else {
                x = v[offset + k - 1] + 1;
            }
            let y = x - k;
            while (x < n && y < m && a[x] === b[y]) {
                x++;
                y++;
            }
            v[offset + k] = x;
            if (x >= n && y >= m) {
                found = d;
                break;
            }
        }
        trace.push(v.slice(offset - d, offset + d + 1));
    }

    // Walk back through the trace, collecting the diagonal moves (matches).
    const pairs: [number, number][] = [];
    let x = n;
    let y = m;
    for (let d = found; d > 0; d--) {
        const previous = trace[d - 1];
        const get = (k: number) => previous[k + d - 1];
        const k = x - y;
        const previousK = k === -d || (k !== d && get(k - 1) < get(k + 1)) ? k + 1 : k - 1;
        const previousX = get(previousK);
        const previousY = previousX - previousK;
        const snakeStartX = previousK === k + 1 ? previousX : previousX + 1;
        while (x > snakeStartX) {
            x--;
            y--;
            pairs.push([x, y]);
        }
        x = previousX;
        y = previousY;
    }
    while (x > 0 && y > 0) {
        x--;
        y--;
        pairs.push([x, y]);
    }
    return pairs.reverse();
}

/** Matched line pairs between two line arrays (common prefix and suffix are matched directly). */
export function matchLines(a: string[], b: string[], maxD = 3000): [number, number][] {
    let start = 0;
    while (start < a.length && start < b.length && a[start] === b[start]) {
        start++;
    }
    let endA = a.length;
    let endB = b.length;
    while (endA > start && endB > start && a[endA - 1] === b[endB - 1]) {
        endA--;
        endB--;
    }

    const ids = new Map<string, number>();
    const toIds = (lines: string[]) =>
        Int32Array.from(lines, (line) => {
            let id = ids.get(line);
            if (id === undefined) {
                id = ids.size;
                ids.set(line, id);
            }
            return id;
        });
    // If the middle is too different, match nothing in it: everything there counts as a meaningful change.
    const middle = myersMatches(toIds(a.slice(start, endA)), toIds(b.slice(start, endB)), maxD) ?? [];

    const pairs: [number, number][] = [];
    for (let i = 0; i < start; i++) {
        pairs.push([i, i]);
    }
    for (const [i, j] of middle) {
        pairs.push([i + start, j + start]);
    }
    for (let k = 0; k < a.length - endA; k++) {
        pairs.push([endA + k, endB + k]);
    }
    return pairs;
}

export interface ComparedLines {
    hunks: Hunk[];
    noiseLines: number;
    noisePairs: [string, string][];
}

export function compareTexts(oldText: string, newText: string, relativePath: string, rules: Set<string>): ComparedLines {
    const oldLines = splitLines(oldText);
    const newLines = splitLines(newText);
    const pairs = matchLines(normalizeLines(oldLines, relativePath, rules), normalizeLines(newLines, relativePath, rules));

    const hunks: Hunk[] = [];
    const noisePairs: [string, string][] = [];
    let i = 0;
    let j = 0;
    for (const [pi, pj] of [...pairs, [oldLines.length, newLines.length] as [number, number]]) {
        if (pi > i || pj > j) {
            hunks.push({ oldStart: i, oldLines: oldLines.slice(i, pi), newStart: j, newLines: newLines.slice(j, pj) });
        }
        if (pi < oldLines.length && oldLines[pi] !== newLines[pj]) {
            noisePairs.push([oldLines[pi], newLines[pj]]);
        }
        i = pi + 1;
        j = pj + 1;
    }
    return { hunks, noiseLines: noisePairs.length, noisePairs };
}

/** Classify every file changed in the branch against its previous version. */
export function buildReport(dir: string, options: ReviewOptions = {}): ReviewReport {
    const root = gitRoot(dir);
    const baseRef = options.baseRef ?? 'origin/master';
    const rules = new Set(options.rules ?? ALL_RULE_IDS);
    const heads = git(root, ['rev-parse', 'HEAD', baseRef]);
    const mergeBase = mergeBaseOf(root, baseRef);
    const changed = listChangedFiles(root, mergeBase);
    // Taken before any file is read, so that a change made during the scan shows up as a new fingerprint.
    const signature = signatureOf(
        heads,
        changed,
        changed.map((file) => fs.statSync(path.join(root, file.path), { throwIfNoEntry: false }))
    );

    // Batch the historical reads for in-place edits with the old versions of newly added files.
    const modified = new Set(changed.filter((f) => f.status === 'M' && /\.(dvc|ipynb)$/i.test(f.path)).map((f) => f.path));
    const additions = changed.filter((f) => f.status === 'A').map((f) => f.path);
    const history = new PreviousVersions(root, mergeBase, additions, [...modified]);
    const deleted = new Set(changed.filter((f) => f.status === 'D').map((f) => f.path));
    const files: FileReport[] = [];
    const pairs: { path: string; previousPath: string }[] = [];
    for (const { status, path: relativePath } of changed) {
        const absolutePath = path.join(root, relativePath);
        if (modified.has(relativePath)) {
            pairs.push({ path: relativePath, previousPath: relativePath });
        } else if (status === 'A' && versionInPath(relativePath) && fs.existsSync(absolutePath)) {
            const previous = history.previous(relativePath);
            if (previous) {
                pairs.push({ path: relativePath, previousPath: previous });
            } else {
                files.push({ category: 'noPrevious', path: relativePath, gitStatus: status });
            }
        } else {
            files.push({ category: baseDiffCategory(relativePath), path: relativePath, gitStatus: status });
        }
    }

    const oldFiles = history.read([...new Set(pairs.map((pair) => pair.previousPath))]);
    for (const pair of pairs) {
        const inPlace = pair.path === pair.previousPath;
        const report: FileReport = {
            category: inPlace ? 'other' : 'identical',
            path: pair.path,
            previousBlob: history.oid(pair.previousPath),
        };
        if (inPlace) {
            report.gitStatus = 'M';
        } else {
            report.previousPath = pair.previousPath;
            report.replacesDeleted = deleted.has(pair.previousPath);
            report.previousVersion = versionInPath(pair.previousPath)!;
            report.currentVersion = versionInPath(pair.path)!;
        }
        const oldBuffer = oldFiles.get(pair.previousPath)!;
        const newBuffer = fs.readFileSync(path.join(root, pair.path));
        const different = !oldBuffer.equals(newBuffer);
        if (different && /\.ipynb$/i.test(pair.path)) {
            const notebook = compareNotebooks(oldBuffer.toString('utf8'), newBuffer.toString('utf8'), rules);
            if (notebook) {
                report.notebook = notebook.changes;
                report.category = notebook.changes.trivial ? 'noiseOnly' : 'meaningful';
            } else {
                report.category = 'meaningful';
                report.warning = 'Cannot parse notebook. Review the raw file.';
            }
        } else if (different) {
            const compared = compareTexts(oldBuffer.toString('utf8'), newBuffer.toString('utf8'), pair.path, rules);
            report.hunks = compared.hunks;
            report.noiseLines = compared.noiseLines;
            report.noisePairs = compared.noisePairs;
            report.added = compared.hunks.reduce((total, hunk) => total + hunk.newLines.length, 0);
            report.removed = compared.hunks.reduce((total, hunk) => total + hunk.oldLines.length, 0);
            report.category = compared.hunks.length > 0 ? 'meaningful' : 'noiseOnly';
        }
        files.push(report);
    }

    const versioned = pairs.filter((pair) => pair.path !== pair.previousPath);
    const missing = findMissingInNew(root, history, versioned).filter((file) =>
        !files.some((changed) => changed.path === file.path && changed.gitStatus !== 'D')
    );
    // Keep an unrelated deletion visible. A paired deletion or a dropped companion already has its own row.
    const represented = new Set([...oldFiles.keys(), ...missing.map((file) => file.path)]);
    const visible = files.filter((file) => file.gitStatus !== 'D' || !represented.has(file.path));
    visible.push(...missing);
    // A deleted old copy whose file still has a newer version was already replaced before this branch.
    for (const file of visible) {
        const newer = file.gitStatus === 'D' && file.category === 'other' ? newerOnDisk(root, file.path) : undefined;
        if (newer) {
            file.category = 'superseded';
            file.newerPath = newer;
        }
    }
    for (const file of visible) {
        const added = file.gitStatus === 'A' || file.previousPath;
        if (added && /\.ipynb$/i.test(file.path) && !file.path.startsWith('docs/analyses/')) {
            file.warning = 'New notebooks belong in docs/analyses/.';
        }
    }
    visible.sort((a, b) => a.path.localeCompare(b.path));
    return { root, baseRef, mergeBase, signature, files: visible };
}

/**
 * Files of an updated step that exist in its previous version folder but not in the new one (e.g. a dropped
 * .countries.json or .corrections.yml). A file counts as belonging to an updated step when its name starts with the
 * same step name (the part before the first dot) as a file in the new folder.
 */
function findMissingInNew(root: string, history: PreviousVersions, pairs: { path: string; previousPath: string }[]): FileReport[] {
    const folderPairs = new Map<string, Set<string>>();
    for (const pair of pairs) {
        const previous = path.posix.dirname(pair.previousPath);
        const current = path.posix.dirname(pair.path);
        const folders = folderPairs.get(current) ?? new Set<string>();
        folders.add(previous);
        folderPairs.set(current, folders);
    }
    const missing: FileReport[] = [];
    for (const [currentFolder, previousFolders] of folderPairs) {
        const currentFiles = new Set(fs.readdirSync(path.join(root, currentFolder), { withFileTypes: true })
            .filter((entry) => entry.isFile()).map((entry) => entry.name));
        const currentSteps = new Set([...currentFiles].map((name) => name.split('.')[0]));
        const candidates = new Set([...previousFolders].flatMap((folder) => history.names(folder)));
        for (const name of candidates) {
            if (currentFiles.has(name) || !currentSteps.has(name.split('.')[0])) {
                continue;
            }
            // Skip it if a more recent version folder than this one also has the file.
            const previous = history.previous(path.posix.join(currentFolder, name));
            if (previous && previousFolders.has(path.posix.dirname(previous))) {
                missing.push({
                    category: 'missingInNew',
                    path: previous,
                    previousBlob: history.oid(previous),
                    previousVersion: versionInPath(previous)!,
                    currentVersion: versionInPath(currentFolder)!,
                });
            }
        }
    }
    return missing;
}
