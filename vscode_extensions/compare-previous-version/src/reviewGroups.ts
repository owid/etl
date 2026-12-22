/** Shared by the tree and CLI. A file's location determines its group, independently of how it changed. */
import type { FileReport } from './versionDiff';

const CHANNELS = {
    Snapshot: 'snapshots/',
    Meadow: 'etl/steps/data/meadow/',
    Garden: 'etl/steps/data/garden/',
    Grapher: 'etl/steps/data/grapher/',
    External: 'etl/steps/data/external/',
    'Open Numbers': 'etl/steps/data/open_numbers/',
    Viz: 'etl/steps/viz/',
    Export: 'etl/steps/export/',
    DAG: 'dag/',
    Analyses: 'docs/analyses/',
};
const channels = Object.keys(CHANNELS) as (keyof typeof CHANNELS)[];
const SECTIONS = [...channels, 'ETL core', 'Tools', 'Docs'] as const;
type Section = (typeof SECTIONS)[number];

export function sectionOf(file: string): Section {
    const channel = channels.find((label) => file.startsWith(CHANNELS[label]));
    if (channel) {
        return channel;
    }
    if (file.startsWith('docs/') || /^[^/]+\.(md|rst)$/i.test(file) || file === 'LICENSE') {
        return 'Docs';
    }
    if (/^(etl|lib|tests|schemas|api_search)\//.test(file)) {
        return 'ETL core';
    }
    return 'Tools';
}

export function changeLabel(file: FileReport): string {
    if (file.category === 'missingInNew' || file.gitStatus === 'D') {
        return 'Dropped';
    }
    if (file.category === 'noPrevious' || file.gitStatus === 'A') {
        return 'Added';
    }
    return file.category === 'identical' ? 'Unchanged' : 'Modified';
}

// Order within a folder and in the CLI. Only the first three statuses need review.
const STATUSES = ['Updated', 'New', 'Deleted', 'Trivial changes', 'Unchanged', 'Archived'] as const;
type Status = (typeof STATUSES)[number];

export function needsReview(file: FileReport): boolean {
    const status = statusOf(file);
    return status === 'Updated' || status === 'New' || status === 'Deleted';
}

export function statusOf(file: FileReport): Status {
    // Warnings (for example a misplaced notebook) must stay in the review queue.
    if (!file.warning) {
        switch (file.category) {
            case 'dagArchive':
                return 'Archived';
            case 'noiseOnly':
                return 'Trivial changes';
            case 'identical':
                return 'Unchanged';
        }
    }
    switch (changeLabel(file)) {
        case 'Added':
            return 'New';
        case 'Dropped':
            return 'Deleted';
        default:
            return 'Updated';
    }
}

function bySection(files: FileReport[]) {
    const sections = new Map<Section, FileReport[]>();
    for (const file of files) {
        const section = sectionOf(file.path);
        const members = sections.get(section) ?? [];
        members.push(file);
        sections.set(section, members);
    }
    return SECTIONS.flatMap((section) => {
        const members = sections.get(section);
        return members ? [{ section, files: members }] : [];
    });
}

/** Keep the CLI's flat headings and status order. */
export function reviewGroups(files: FileReport[]) {
    return bySection(files).flatMap(({ section, files }) =>
        STATUSES.flatMap((status) => {
            const members = files.filter((file) => statusOf(file) === status);
            return members.length ? [{ section, status, files: members }] : [];
        })
    );
}

export interface ReviewFolder {
    name: string;
    folders: ReviewFolder[];
    files: FileReport[];
}

/** Fold a chain of single-child directories into one path, stopping at files or a fork. */
function compactFolder(files: FileReport[], offset: number): ReviewFolder {
    const folder: ReviewFolder = { name: '', folders: [], files: [] };
    const children = new Map<string, FileReport[]>();
    for (const file of files) {
        const slash = file.path.indexOf('/', offset);
        if (slash < 0) {
            folder.files.push(file);
        } else {
            const name = file.path.slice(offset, slash);
            const members = children.get(name) ?? [];
            members.push(file);
            children.set(name, members);
        }
    }
    for (const [name, members] of children) {
        const child = compactFolder(members, offset + name.length + 1);
        child.name = child.name ? `${name}/${child.name}` : name;
        folder.folders.push(child);
    }
    if (!folder.files.length && folder.folders.length === 1) {
        return folder.folders[0];
    }
    folder.files.sort((a, b) => STATUSES.indexOf(statusOf(a)) - STATUSES.indexOf(statusOf(b)));
    return folder;
}

export function reviewFolders(files: FileReport[]) {
    return bySection(files).map(({ section, files }) => {
        const prefix = section in CHANNELS ? CHANNELS[section as keyof typeof CHANNELS] : '';
        return { section, folder: compactFolder(files, prefix.length) };
    });
}
