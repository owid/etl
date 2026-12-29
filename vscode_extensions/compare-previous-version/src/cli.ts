/**
 * Print which files of a branch changed meaningfully against their previous versions.
 *
 * Usage: node dist/cli.js [repo dir] [--base origin/master] [--offline] [--hunks] [--noise] [--all] [--json] [--rules dvc-outs,dvc-date-accessed,...]
 *
 * --hunks prints the meaningful hunks, --noise prints the line pairs whose only change is a date or hash, --all also lists identical files.
 */
import { ghRunner } from './githubSync';
import { resolveBase } from './reviewBase';
import { ALL_RULE_IDS, buildReport, FileReport } from './versionDiff';
import { changeLabel, reviewGroups, sectionOf, statusOf } from './reviewGroups';
import { notebookLabel } from './notebooks';

async function main() {
    const args = process.argv.slice(2);
    const option = (name: string) => {
        const index = args.indexOf(name);
        return index >= 0 ? args.splice(index, 2)[1] : undefined;
    };
    const flag = (name: string) => {
        const index = args.indexOf(name);
        return index >= 0 ? args.splice(index, 1).length > 0 : false;
    };
    const explicitBase = option('--base');
    const offline = flag('--offline');
    const rules = option('--rules')?.split(',') ?? ALL_RULE_IDS;
    const showHunks = flag('--hunks');
    const showNoise = flag('--noise');
    const showAll = flag('--all');
    const asJson = flag('--json');
    const dir = args[0] ?? process.cwd();

    const base = await resolveBase(
        dir,
        explicitBase ?? 'origin/master',
        offline || explicitBase ? undefined : ghRunner(dir, 'gh')
    );
    const report = buildReport(dir, { baseRef: base.ref, rules });
    if (asJson) {
        console.log(
            JSON.stringify(
                {
                    ...report,
                    baseLabel: base.label,
                    files: report.files.map((file) => ({
                        ...file,
                        section: sectionOf(file.path),
                        subgroup: statusOf(file),
                        change: changeLabel(file),
                    })),
                },
                null,
                2
            )
        );
        return;
    }

    console.log(`Base: ${base.label} (merge base ${report.mergeBase.slice(0, 10)})`);
    console.log(`Trivial change rules: ${rules.join(', ') || 'none'}`);
    for (const group of reviewGroups(report.files)) {
        console.log(`\n== ${group.section} · ${group.status} (${group.files.length})`);
        if (!showAll && group.status === 'Unchanged') {
            continue;
        }
        for (const file of group.files) {
            console.log(`  ${describe(file)}`);
            if (showHunks && file.hunks) {
                for (const hunk of file.hunks) {
                    console.log(
                        `    @@ -${hunk.oldStart + 1},${hunk.oldLines.length} +${hunk.newStart + 1},${hunk.newLines.length} @@`
                    );
                    hunk.oldLines.forEach((line) => console.log(`    -${line}`));
                    hunk.newLines.forEach((line) => console.log(`    +${line}`));
                }
            }
            if (showNoise && file.noisePairs) {
                for (const [oldLine, newLine] of file.noisePairs) {
                    console.log(`    date/hash -${oldLine}`);
                    console.log(`    date/hash +${newLine}`);
                }
            }
        }
    }
}

function describe(file: FileReport): string {
    const details = [];
    if (file.warning) {
        details.push(file.warning);
    }
    if (file.previousVersion) {
        details.push(`from ${file.previousVersion}`);
    }
    if (file.newerPath) {
        details.push(`newer version in ${file.newerPath}`);
    }
    if (file.notebook) {
        details.push(notebookLabel(file.notebook));
    } else if (file.hunks) {
        details.push(`+${file.added} −${file.removed}`, `${file.noiseLines} date/hash lines`);
    }
    return `${file.path}${details.length ? '  (' + details.join(', ') + ')' : ''}`;
}

main();
