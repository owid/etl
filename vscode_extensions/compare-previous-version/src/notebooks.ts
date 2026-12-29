import { isDeepStrictEqual } from 'node:util';

export const NOTEBOOK_RULES = [
    { id: 'notebook-execution-count', description: 'Execution counts on code cells and their execute_result outputs.' },
    { id: 'notebook-execution-time', description: 'Jupyter execution timestamps on code cells.' },
];

type Fields = Record<string, unknown>;

function fields(value: unknown): value is Fields {
    return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function parseNotebook(text: string) {
    try {
        const document = JSON.parse(text);
        if (!fields(document) || !Array.isArray(document.cells) || !document.cells.every(fields)) {
            return undefined;
        }
        return { document, cells: document.cells as Fields[] };
    } catch (error) {
        if (error instanceof SyntaxError) {
            return undefined;
        }
        throw error;
    }
}

const TIMESTAMPS = {
    execution: [
        'iopub.execute_input',
        'iopub.status.busy',
        'iopub.status.idle',
        'shell.execute_reply',
        'shell.execute_reply.started',
    ],
    ExecuteTime: ['start_time', 'end_time'],
};

// Only touch the schema fields that record a run. Output data and custom metadata can contain the same keys.
function normalize(cell: Fields, rules: Set<string>): void {
    if (cell.cell_type !== 'code') {
        return;
    }
    if (rules.has('notebook-execution-count')) {
        if (Number.isSafeInteger(cell.execution_count)) {
            cell.execution_count = null;
        }
        if (Array.isArray(cell.outputs)) {
            for (const output of cell.outputs) {
                if (
                    fields(output) &&
                    output.output_type === 'execute_result' &&
                    Number.isSafeInteger(output.execution_count)
                ) {
                    output.execution_count = null;
                }
            }
        }
    }
    if (!rules.has('notebook-execution-time') || !fields(cell.metadata)) {
        return;
    }
    for (const [container, keys] of Object.entries(TIMESTAMPS)) {
        const times = cell.metadata[container];
        if (fields(times) && Object.keys(times).length) {
            for (const key of keys) {
                if (typeof times[key] === 'string') {
                    delete times[key];
                }
            }
            if (!Object.keys(times).length) {
                delete cell.metadata[container];
            }
        }
    }
}

export interface NotebookChanges {
    trivial: boolean;
    sourceChanged: boolean;
    outputsChanged: boolean;
}

/** Compare parsed notebooks. Never hide a parse failure or treat arbitrary metadata as execution noise. */
export function compareNotebooks(before: string, after: string, rules: Set<string>) {
    const old = parseNotebook(before);
    const current = parseNotebook(after);
    if (!old || !current) {
        return undefined;
    }
    const changed = !isDeepStrictEqual(old.document, current.document);
    for (const notebook of [old, current]) {
        notebook.cells.forEach((cell) => normalize(cell, rules));
    }
    const sources = (cells: Fields[]) => cells.map((cell) => [cell.cell_type, cell.source]);
    const outputs = (cells: Fields[]) =>
        cells.map((cell) => cell.outputs).filter((value) => Array.isArray(value) && value.length);
    const changes: NotebookChanges = {
        trivial: changed && isDeepStrictEqual(old.document, current.document),
        sourceChanged: !isDeepStrictEqual(sources(old.cells), sources(current.cells)),
        outputsChanged: !isDeepStrictEqual(outputs(old.cells), outputs(current.cells)),
    };
    return { changes, old: old.document, current: current.document, formattingOnly: !changed };
}

export function notebookLabel(changes: NotebookChanges): string {
    if (changes.trivial) {
        return 'Execution details';
    }
    if (changes.sourceChanged) {
        return changes.outputsChanged ? 'Cells and outputs' : 'Cells';
    }
    return changes.outputsChanged ? 'Outputs' : 'Metadata or formatting';
}
