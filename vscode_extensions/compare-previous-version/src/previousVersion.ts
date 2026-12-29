import { execFileSync } from 'child_process';
import * as fs from 'fs';
import * as path from 'path';

export const VERSION_PATTERN = /^\d{4}-\d{2}-\d{2}$/;

// A review must never fetch missing objects in a partial clone or refresh a worktree's index.
export const readOnlyGit = { ...process.env, GIT_NO_LAZY_FETCH: '1', GIT_OPTIONAL_LOCKS: '0' };

export function versionInPath(relativePath: string): string | null {
    return relativePath.split(/[\\/]/).find((part) => VERSION_PATTERN.test(part)) ?? null;
}

/** Preserve the standalone shortcut in folders without a Git comparison base. */
export function previousOnDisk(file: string): string | undefined {
    const parts = file.split(path.sep);
    const index = parts.findIndex((part) => VERSION_PATTERN.test(part));
    if (index < 0) {
        return undefined;
    }
    const parent = parts.slice(0, index).join(path.sep) || path.sep;
    const versions = fs.readdirSync(parent).filter((name) => VERSION_PATTERN.test(name) && name < parts[index]);
    for (const version of versions.sort().reverse()) {
        const candidate = path.join(parent, version, ...parts.slice(index + 1));
        if (fs.existsSync(candidate)) {
            return candidate;
        }
    }
}

/** The latest later version of a file that is still in the working tree, if any. */
export function newerOnDisk(root: string, relativePath: string): string | undefined {
    const parts = relativePath.split('/');
    const index = parts.findIndex((part) => VERSION_PATTERN.test(part));
    if (index < 0) {
        return undefined;
    }
    const parent = path.join(root, ...parts.slice(0, index));
    const versions = fs.existsSync(parent)
        ? fs.readdirSync(parent).filter((name) => VERSION_PATTERN.test(name) && name > parts[index])
        : [];
    for (const version of versions.sort().reverse()) {
        const candidate = [...parts.slice(0, index), version, ...parts.slice(index + 1)].join('/');
        if (fs.existsSync(path.join(root, candidate))) {
            return candidate;
        }
    }
}

function gitBytes(root: string, args: string[], input?: string): Buffer {
    return execFileSync('git', args, {
        cwd: root,
        env: readOnlyGit,
        input,
        maxBuffer: 256 * 1024 * 1024,
        stdio: ['pipe', 'pipe', 'pipe'],
    });
}

/** Index the namespaces of dated additions and specific modified files once per scan. */
export class PreviousVersions {
    private blobs = new Map<string, string>();
    private folders = new Map<string, string[]>();
    private versions = new Map<string, Set<string>>();

    constructor(
        private root: string,
        ref: string,
        additions: string[],
        modified: string[] = []
    ) {
        const parents = new Set(modified);
        for (const file of additions) {
            const parts = file.split('/');
            const index = parts.findIndex((part) => VERSION_PATTERN.test(part));
            if (index >= 0) {
                parents.add(parts.slice(0, index).join('/') || '.');
            }
        }
        if (!parents.size) {
            return;
        }
        const tree = gitBytes(root, ['--literal-pathspecs', 'ls-tree', '-rz', ref, '--', ...parents]);
        for (const entry of tree.toString().split('\0')) {
            const tab = entry.indexOf('\t');
            const [, type, oid] = entry.slice(0, tab).split(' ');
            if (type !== 'blob') {
                continue;
            }
            const file = entry.slice(tab + 1);
            this.blobs.set(file, oid);
            const version = versionInPath(file);
            if (!version) {
                continue;
            }
            const folder = path.posix.dirname(file);
            const names = this.folders.get(folder) ?? [];
            names.push(path.posix.basename(file));
            this.folders.set(folder, names);
            const key = this.key(file);
            const dates = this.versions.get(key) ?? new Set<string>();
            dates.add(version);
            this.versions.set(key, dates);
        }
    }

    private key(file: string): string {
        const parts = file.split('/');
        parts[parts.findIndex((part) => VERSION_PATTERN.test(part))] = '';
        return parts.join('/');
    }

    /** The nearest earlier date containing this exact file, even if the whole old directory was deleted. */
    previous(file: string): string | undefined {
        const current = versionInPath(file);
        if (!current) {
            return undefined;
        }
        let best = '';
        for (const date of this.versions.get(this.key(file)) ?? []) {
            if (date < current && date > best) {
                best = date;
            }
        }
        if (best) {
            const parts = file.split('/');
            parts[parts.indexOf(current)] = best;
            return parts.join('/');
        }
    }

    names(folder: string): string[] {
        return this.folders.get(folder) ?? [];
    }

    oid(file: string): string {
        return this.blobs.get(file)!;
    }

    /** Use byte lengths from Git's headers, so even multibyte content and empty files round-trip exactly. */
    read(files: string[]): Map<string, Buffer> {
        const result = new Map<string, Buffer>();
        if (!files.length) {
            return result;
        }
        const input = files.map((file) => this.oid(file) + '\n').join('');
        const batch = gitBytes(this.root, ['cat-file', '--batch'], input);
        let cursor = 0;
        for (const file of files) {
            const end = batch.indexOf(10, cursor);
            const [oid, type, size] = batch.toString('ascii', cursor, end).split(' ');
            const next = end + 1 + Number(size);
            if (end < 0 || oid !== this.oid(file) || type !== 'blob' || batch[next] !== 10) {
                throw new Error(`Cannot read the previous version of ${file} from local Git history. Check your clone.`);
            }
            result.set(file, batch.subarray(end + 1, next));
            cursor = next + 1;
        }
        return result;
    }
}
