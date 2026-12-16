/**
 * List the checkouts of a repository: the main one and its git worktrees. No VS Code dependency, so that it can be
 * tested on its own.
 */
import { execFileSync } from 'child_process';
import * as fs from 'fs';

export interface Checkout {
    root: string;
    // Branch name, or undefined when HEAD is detached.
    branch?: string;
    head: string;
}

/** Parse the output of "git worktree list --porcelain", leaving out bare repositories. */
export function parseWorktrees(output: string): Checkout[] {
    const checkouts: Checkout[] = [];
    for (const block of output.split('\n\n')) {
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
