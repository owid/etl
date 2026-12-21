/** Shared by the tree and CLI. A file's location determines its group, independently of how it changed. */
import * as path from 'node:path';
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

/** Only additions and removals need a prefix in the sidebar. A dated replacement is an edit. */
export function reviewFileLabel(file: FileReport): string {
    const name = path.posix.basename(file.path);
    switch (changeLabel(file)) {
        case 'Added':
            return `[New] ${name}`;
        case 'Dropped':
            return `[Deleted] ${name}`;
        default:
            return name;
    }
}

export interface ReviewGroup {
    label: string;
    files: FileReport[];
    subgroups: ReviewGroup[];
}

const SECONDARY = { noiseOnly: 'Trivial changes', identical: 'Unchanged', dagArchive: 'Archive' };

/** Direct children are the review queue. Secondary groups stay available for inspection in their own section. */
export function reviewGroups(files: FileReport[]): ReviewGroup[] {
    const sections = new Map<Section, FileReport[]>();
    for (const file of files) {
        const name = sectionOf(file.path);
        const members = sections.get(name) ?? [];
        members.push(file);
        sections.set(name, members);
    }
    const groups: ReviewGroup[] = [];
    for (const label of SECTIONS) {
        const members = sections.get(label);
        if (!members) {
            continue;
        }
        const direct = members.filter((file) => file.warning || !(file.category in SECONDARY));
        const subgroups: ReviewGroup[] = [];
        for (const [category, name] of Object.entries(SECONDARY)) {
            const children = members.filter((file) => !file.warning && file.category === category);
            if (children.length) {
                subgroups.push({ label: name, files: children, subgroups: [] });
            }
        }
        groups.push({ label, files: direct, subgroups });
    }
    return groups;
}
