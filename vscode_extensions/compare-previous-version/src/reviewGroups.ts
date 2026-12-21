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

// The order here is also the order of the review queue. Groups outside the queue start collapsed.
const STATUSES = [
    { status: 'Updated', needsReview: true },
    { status: 'New', needsReview: true },
    { status: 'Deleted', needsReview: true },
    { status: 'Trivial changes', needsReview: false },
    { status: 'Unchanged', needsReview: false },
    { status: 'Archived', needsReview: false },
] as const;
type Status = (typeof STATUSES)[number]['status'];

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

export interface ReviewGroup<T = FileReport> {
    section: Section;
    status: Status;
    needsReview: boolean;
    files: T[];
}

/** One row per section and status, regardless of which other changes are present. */
export function reviewGroups(files: FileReport[]): ReviewGroup[] {
    const sections = new Map<Section, Map<Status, FileReport[]>>();
    for (const file of files) {
        const section = sectionOf(file.path);
        const status = statusOf(file);
        const byStatus = sections.get(section) ?? new Map<Status, FileReport[]>();
        const members = byStatus.get(status) ?? [];
        members.push(file);
        byStatus.set(status, members);
        sections.set(section, byStatus);
    }

    const groups: ReviewGroup[] = [];
    for (const section of SECTIONS) {
        const byStatus = sections.get(section);
        if (!byStatus) {
            continue;
        }
        for (const { status, needsReview } of STATUSES) {
            const members = byStatus.get(status);
            if (members) {
                groups.push({ section, status, needsReview, files: members });
            }
        }
    }
    return groups;
}
