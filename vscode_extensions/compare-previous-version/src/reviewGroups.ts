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

// Order within a section and in the CLI. Only the first three statuses need review.
const STATUSES = ['Updated', 'New', 'Deleted', 'Trivial changes', 'Unchanged', 'Archived'] as const;
type Status = (typeof STATUSES)[number];
const REVIEW_STATUSES: Status[] = ['Updated', 'New', 'Deleted'];
const LETTERS: Partial<Record<Status, 'M' | 'A' | 'D'>> = { Updated: 'M', New: 'A', Deleted: 'D' };

/** The letter shown next to a file that needs review, as in VS Code's own views. */
export function changeLetter(file: FileReport): 'M' | 'A' | 'D' | undefined {
    return LETTERS[statusOf(file)];
}

export function needsReview(file: FileReport): boolean {
    const status = statusOf(file);
    return status === 'Updated' || status === 'New' || status === 'Deleted';
}

export function statusOf(file: FileReport): Status {
    // Warnings (for example a misplaced notebook) must stay in the review queue.
    if (!file.warning) {
        switch (file.category) {
            case 'dagArchive':
            case 'superseded':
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

export interface ReviewSection {
    section: Section;
    expanded: boolean;
    // Files that need review, listed directly under the section: updated, then new, then deleted.
    files: FileReport[];
    // Files that need no review, in closed groups by status.
    groups: { status: Status; files: FileReport[] }[];
}

function bySection(files: FileReport[]): Map<Section, FileReport[]> {
    const sections = new Map<Section, FileReport[]>();
    for (const file of files) {
        const section = sectionOf(file.path);
        const members = sections.get(section) ?? [];
        members.push(file);
        sections.set(section, members);
    }
    return sections;
}

export function reviewSections(files: FileReport[]): ReviewSection[] {
    const sections = bySection(files);
    return SECTIONS.flatMap((section) => {
        const members = sections.get(section);
        if (!members) {
            return [];
        }
        const withStatus = (status: Status) => members.filter((file) => statusOf(file) === status);
        const review = REVIEW_STATUSES.flatMap(withStatus);
        const groups = STATUSES.filter((status) => !REVIEW_STATUSES.includes(status)).flatMap((status) => {
            const files = withStatus(status);
            return files.length ? [{ status, files }] : [];
        });
        return [{ section, expanded: review.length > 0, files: review, groups }];
    });
}

/** The CLI's flat headings: one per section and status. */
export function reviewGroups(files: FileReport[]) {
    const sections = bySection(files);
    return SECTIONS.flatMap((section) =>
        STATUSES.flatMap((status) => {
            const members = (sections.get(section) ?? []).filter((file) => statusOf(file) === status);
            return members.length ? [{ section, status, files: members }] : [];
        })
    );
}
