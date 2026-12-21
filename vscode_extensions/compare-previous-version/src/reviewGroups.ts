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
const SUBGROUPS = [
    { label: 'Updated', needsReview: true },
    { label: 'New', needsReview: true },
    { label: 'Deleted', needsReview: true },
    { label: 'Trivial changes', needsReview: false },
    { label: 'Unchanged', needsReview: false },
    { label: 'Archived', needsReview: false },
] as const;
type Subgroup = (typeof SUBGROUPS)[number]['label'];

export function subgroupOf(file: FileReport): Subgroup {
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

export interface ReviewGroup {
    label: string;
    needsReview: boolean;
    files: FileReport[];
    subgroups: ReviewGroup[];
}

/** Keep all changes within their section. Fold a single subgroup into its heading to save sidebar space. */
export function reviewGroups(files: FileReport[]): ReviewGroup[] {
    const sections = new Map<Section, Map<Subgroup, FileReport[]>>();
    for (const file of files) {
        const section = sectionOf(file.path);
        const status = subgroupOf(file);
        const byStatus = sections.get(section) ?? new Map<Subgroup, FileReport[]>();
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
        const subgroups: ReviewGroup[] = [];
        for (const status of SUBGROUPS) {
            const members = byStatus.get(status.label);
            if (members) {
                subgroups.push({ ...status, files: members, subgroups: [] });
            }
        }
        if (subgroups.length === 1) {
            const [only] = subgroups;
            groups.push({ ...only, label: `${section} · ${only.label}` });
        } else {
            groups.push({ label: section, needsReview: subgroups.some((group) => group.needsReview), files: [], subgroups });
        }
    }
    return groups;
}
