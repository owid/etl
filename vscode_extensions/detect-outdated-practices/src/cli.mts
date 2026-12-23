/**
 * Command-line runner for the outdated-practice rules, using the exact detector the VS Code extension uses.
 *
 *   node vscode_extensions/detect-outdated-practices/src/cli.mts <file-or-dir> [...] [--json]
 *
 * Paths may be files or directories (searched recursively for .py, .yml and .yaml files), relative to
 * the current directory. With --json each finding names its problem in a sentence, and the full fix guidance of each
 * rule is given once under `guidance`, with how many findings it covers: one rule can match dozens of lines. Rule scopes are matched against each file's path relative to the repo root. Runs with
 * Node's built-in TypeScript support (Node >= 22.18), so it needs no build step and no npm install.
 */
import fs from 'node:fs';
import path from 'node:path';
import { detect, fileTypeOf } from './detector.mts';

const repoRoot = path.resolve(import.meta.dirname, '..', '..', '..');
const args = process.argv.slice(2);
const asJson = args.includes('--json');
const targets = args.filter(a => a !== '--json');

if (targets.length === 0) {
    console.error('Usage: node vscode_extensions/detect-outdated-practices/src/cli.mts <file-or-dir> [...] [--json]');
    process.exit(2);
}

function checkedFiles(target: string): string[] {
    const abs = path.resolve(target);
    if (!fs.existsSync(abs)) {
        console.error(`Not found: ${target}`);
        process.exit(2);
    }
    if (fs.statSync(abs).isFile()) {
        return [abs];
    }
    return fs.readdirSync(abs, { recursive: true, withFileTypes: true })
        .filter(entry => entry.isFile() && fileTypeOf(entry.name) !== undefined)
        .map(entry => path.join(entry.parentPath, entry.name));
}

const files = [...new Set(targets.flatMap(checkedFiles))].sort();
const results = files.flatMap(file => {
    const relativePath = path.relative(repoRoot, file);
    return detect(fs.readFileSync(file, 'utf8'), relativePath).map(finding => ({
        file: relativePath,
        line: finding.line + 1,
        column: finding.start + 1,
        message: finding.message,
    }));
});

// The first sentence of a rule's message names the problem; the rest is how to fix it.
const problemOf = (message: string) => `${message.split('. ')[0].replace(/\.$/, '')}.`;

if (asJson) {
    const guidance = new Map<string, { problem: string; findings: number; message: string }>();
    for (const r of results) {
        const rule = guidance.get(r.message) ?? { problem: problemOf(r.message), findings: 0, message: r.message };
        rule.findings += 1;
        guidance.set(r.message, rule);
    }
    console.log(JSON.stringify({
        files_checked: files.length,
        findings: results.map(r => ({ file: r.file, line: r.line, column: r.column, problem: problemOf(r.message) })),
        guidance: [...guidance.values()],
    }, null, 2));
} else {
    for (const r of results) {
        console.log(`${r.file}:${r.line}:${r.column}: ${problemOf(r.message)}`);
    }
    console.log(`${results.length} finding(s) in ${files.length} file(s) checked.`);
}
