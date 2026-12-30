/**
 * List the checkouts of a repository: the main one and its git worktrees. No VS Code dependency, so that it can be
 * tested on its own.
 */
import { execFile, execFileSync } from 'child_process';
import * as fs from 'fs';
import { readOnlyGit } from './previousVersion';

export interface Checkout {
    root: string;
    // Branch name, or undefined when HEAD is detached.
    branch?: string;
    head: string;
    // The repository's main checkout, rather than one of its worktrees.
    isMain: boolean;
}

/** Parse the output of "git worktree list --porcelain", leaving out bare repositories. */
export function parseWorktrees(output: string): Checkout[] {
    const checkouts: Checkout[] = [];
    // Git lists the main checkout first (or the bare repository, when there is no main checkout).
    for (const [index, block] of output.split('\n\n').entries()) {
        const fields = new Map<string, string>();
        for (const line of block.split('\n')) {
            const space = line.indexOf(' ');
            fields.set(space < 0 ? line : line.slice(0, space), space < 0 ? '' : line.slice(space + 1));
        }
        const root = fields.get('worktree');
        if (!root || fields.has('bare')) {
            continue;
        }
        checkouts.push({
            root,
            branch: fields.get('branch')?.replace(/^refs\/heads\//, ''),
            head: fields.get('HEAD') ?? '',
            isMain: index === 0,
        });
    }
    return checkouts;
}

/** The checkouts of the repository that contains a folder, without the worktrees whose folder was deleted. */
export function listCheckouts(dir: string): Checkout[] {
    const output = execFileSync('git', ['worktree', 'list', '--porcelain'], {
        cwd: dir,
        encoding: 'utf8',
        stdio: ['ignore', 'pipe', 'pipe'],
    });
    return parseWorktrees(output)
        .filter((checkout) => fs.existsSync(checkout.root))
        .map((checkout) => ({ ...checkout, root: fs.realpathSync(checkout.root) }));
}

/** How to show a checkout's branch. */
export function branchLabel(checkout: Checkout): string {
    return checkout.branch ?? `detached at ${checkout.head.slice(0, 7)}`;
}

/** Whether a checkout has no uncommitted changes and no untracked files (ignored files don't count). */
export function isClean(root: string): Promise<boolean> {
    return new Promise((resolve) => {
        // Untracked files are asked for explicitly, since a user's git config can hide them (status.showUntrackedFiles).
        const args = ['status', '--porcelain', '--untracked-files=normal'];
        execFile('git', args, { cwd: root, env: readOnlyGit, maxBuffer: 64 * 1024 * 1024 }, (error, stdout) =>
            resolve(!error && stdout.trim() === '')
        );
    });
}
