import { strict as assert } from 'node:assert';
import { execFileSync } from 'node:child_process';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { test, TestContext } from 'node:test';
import { fetchReviewState, findPullRequest, GhRunner, reviewPaths, TargetChanges, ViewedState } from '../githubSync';
import { resolveBase } from '../reviewBase';
import { compareNotebooks } from '../notebooks';
import { needsReview, reviewGroups, reviewSections, sectionOf, statusOf } from '../reviewGroups';
import { ALL_RULE_IDS, buildReport, checkoutSignature, FileReport, readGitFile } from '../versionDiff';

function repository(t: TestContext) {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'version-diff-'));
    t.after(() => fs.rmSync(root, { recursive: true, force: true }));
    const git = (...args: string[]) =>
        execFileSync(
            'git',
            [
                '-c',
                'user.name=Test',
                '-c',
                'user.email=test@example.org',
                '-c',
                'commit.gpgsign=false',
                '-c',
                'core.hooksPath=/dev/null',
                ...args,
            ],
            { cwd: root, encoding: 'utf8' }
        ).trim();
    const write = (file: string, text: string) => {
        fs.mkdirSync(path.join(root, path.dirname(file)), { recursive: true });
        fs.writeFileSync(path.join(root, file), text);
    };
    const commit = () => {
        git('add', '.');
        git('commit', '-qm', 'fixture');
        return git('rev-parse', 'HEAD');
    };
    git('init', '-q', '-b', 'topic');
    write('readme', 'original');
    const stale = commit();
    git('update-ref', 'refs/remotes/origin/master', stale);
    return { root, git, write, commit, stale };
}

test('deleting the old version preserves the comparisons and exposes dropped companions once', async (t) => {
    const { root, write, git, commit } = repository(t);
    const old = 'garden/2024-01-01/';
    const current = 'garden/2025-01-01/';
    write('garden/2023-01-01/a.py', 'older');
    write(old + 'a.py', 'café\n');
    write(old + 'a.meta.yml', 'title: test');
    write(old + 'a.csv.dvc', 'outs:\n- md5: abc');
    write(old + 'a.empty', '');
    write(old + 'unrelated.py', 'retired');
    const baseRef = commit();
    write(current + 'a.py', 'edited');
    write(current + 'a.csv.dvc', 'outs:\n- md5: def');
    write(current + 'a.empty', '');
    write(current + 'new.py', 'new');
    const before = buildReport(root, { baseRef });
    git('rm', '-qr', old);
    commit();
    const after = buildReport(root, { baseRef });
    assert.equal(after.signature, await checkoutSignature(root, baseRef));
    assert.deepEqual(after.files.map((file) => file.category).sort(), [
        'identical',
        'meaningful',
        'missingInNew',
        'noPrevious',
        'noiseOnly',
        'other',
    ]);
    for (const file of before.files) {
        const match = after.files.find((row) => row.path === file.path)!;
        assert.equal(match.category, file.category);
        assert.equal(match.previousBlob, file.previousBlob);
        assert.deepEqual(match.hunks, file.hunks);
    }
    const pair = after.files.find((file) => file.category === 'meaningful')!;
    assert.equal(pair.previousPath, old + 'a.py');
    assert.equal(pair.hunks![0].oldLines[0], 'café');
    const missing = after.files.find((file) => file.category === 'missingInNew')!;
    assert.equal(readGitFile(root, after.mergeBase, missing.path), 'title: test');
    assert.equal(after.files.find((file) => file.category === 'other')!.path, old + 'unrelated.py');
    const states = new Map<string, ViewedState>([[pair.path, 'VIEWED']]);
    assert.deepEqual(reviewPaths(pair, states), [pair.path]);
    states.set(pair.previousPath!, 'UNVIEWED');
    assert.deepEqual(reviewPaths(pair, states), [pair.path, pair.previousPath]);
    assert.deepEqual(
        reviewPaths(
            before.files.find((file) => file.path === pair.path)!,
            states
        ),
        [pair.path]
    );
});

test('deleted old copies that still have a newer version are archived, and the rest are deleted', (t) => {
    const { root, write, git, commit } = repository(t);
    const garden = 'etl/steps/data/garden/ns/';
    write(garden + '2023-01-01/a.py', 'oldest');
    write(garden + '2023-01-01/gone.py', 'dropped long ago');
    write(garden + '2024-01-01/a.py', 'old');
    write(garden + '2024-01-01/retired.py', 'retired');
    const baseRef = commit();
    write(garden + '2025-01-01/a.py', 'new');
    git('rm', '-qr', garden + '2023-01-01', garden + '2024-01-01');
    commit();
    const { files } = buildReport(root, { baseRef });
    const byPath = new Map(files.map((file) => [file.path, file]));
    const oldest = byPath.get(garden + '2023-01-01/a.py')!;
    assert.equal(oldest.category, 'superseded');
    assert.equal(oldest.newerPath, garden + '2025-01-01/a.py');
    assert.equal(statusOf(oldest), 'Archived');
    assert.ok(!needsReview(oldest));
    assert.equal(statusOf(byPath.get(garden + '2023-01-01/gone.py')!), 'Deleted');
    assert.equal(statusOf(byPath.get(garden + '2024-01-01/retired.py')!), 'Deleted');
    assert.equal(byPath.get(garden + '2025-01-01/a.py')!.previousPath, garden + '2024-01-01/a.py');
    assert.ok(!byPath.has(garden + '2024-01-01/a.py'));
    assert.deepEqual(
        reviewSections(files)[0].groups.map(({ status, expanded, files }) => [status, expanded, files.length]),
        [
            ['Updated', true, 1],
            ['Deleted', true, 2],
            ['Archived', false, 1],
        ]
    );
});

test('same-name matching is per file and ignores changes to the old copy', (t) => {
    const { root, write, commit } = repository(t);
    write('data set/2023-01-01/x.meta.yml', 'title: hello');
    write('data set/2024-05-01/x.py', 'old');
    const baseRef = commit();
    write('data set/2024-05-01/x.py', 'new');
    write('data set/2025-03-01/x.py', 'new');
    write('data set/2025-03-01/x.meta.yml', 'title: hello');
    const { files } = buildReport(root, { baseRef });
    assert.equal(files.find((f) => f.category === 'meaningful')!.previousVersion, '2024-05-01');
    assert.equal(files.find((f) => f.category === 'identical')!.previousVersion, '2023-01-01');
    assert.equal(files.find((f) => f.category === 'other')!.gitStatus, 'M');
});

test('a stale tracking branch, local commits and untracked edits need no fetch', async (t) => {
    const { root, write, git, commit, stale } = repository(t);
    write('bot.dvc', 'upstream');
    const base = commit();
    write('pushed.py', 'pushed');
    const head = commit();
    write('local.py', 'unpushed');
    commit();
    write('new.py', 'untracked');
    const pr = { id: 'id', number: 1, url: 'url', state: 'OPEN', headRefOid: head, baseRefName: 'master', baseRefOid: base };
    const calls: string[] = [];
    const run: GhRunner = async (args) => {
        calls.push(args[0]);
        return { code: 0, stdout: args[0] === 'pr' ? JSON.stringify(pr) : base, stderr: '' };
    };
    const refs = git('show-ref');
    const lookup = findPullRequest(run);
    const local = await resolveBase(root, 'origin/master', run, lookup);
    assert.deepEqual(calls, ['pr']);
    assert.equal(local.ref, base);
    pr.baseRefOid = 'a'.repeat(40);
    const remote = findPullRequest(run);
    for (let i = 0; i < 2; i++) {
        const resolved = await resolveBase(root, 'origin/master', run, remote);
        assert.deepEqual(
            buildReport(root, { baseRef: resolved.ref }).files.map((f) => f.path),
            ['local.py', 'new.py', 'pushed.py']
        );
    }
    assert.deepEqual(calls, ['pr', 'pr', 'api']);
    assert.equal(git('show-ref'), refs);
    assert.equal(git('rev-parse', 'origin/master'), stale);
    assert.equal(fs.existsSync(path.join(root, '.git', 'FETCH_HEAD')), false);
});

test('merging the target locally before pushing keeps upstream files out of the review', async (t) => {
    const { root, git, write, commit, stale } = repository(t);
    write('topic.py', 'pushed');
    const head = commit();
    git('switch', '-qc', 'master', stale);
    write('upstream.py', 'merged from master');
    const target = commit();
    git('update-ref', 'refs/remotes/origin/master', target);
    git('switch', '-q', 'topic');
    const pr = { id: 'id', number: 1, url: 'url', headRefOid: head, baseRefName: 'master', baseRefOid: stale };
    const never: GhRunner = async () => assert.fail('unexpected request');
    const scan = async () => {
        const base = await resolveBase(root, 'origin/master', never, Promise.resolve({ pr }));
        return buildReport(root, { baseRef: base.ref });
    };
    assert.equal((await scan()).mergeBase, stale);
    git('merge', '-q', '--no-edit', 'origin/master');
    write('local.py', 'untracked');
    const report = await scan();
    assert.deepEqual(report.files.map((file) => file.path), ['local.py', 'topic.py']);
    assert.equal(report.mergeBase, target);
    assert.equal(git('rev-parse', 'origin/master'), target);
});

test('the PR base can stay at the merge base while the live target changes both a file and a predecessor', async (t) => {
    const { root, git, write, commit } = repository(t);
    const previousPath = 'garden/2025-01-01/step.py';
    const currentPath = 'garden/2026-01-01/step.py';
    write(previousPath, 'old');
    const base = commit();
    write(currentPath, 'old');
    write('readme', 'branch');
    const head = commit();
    git('switch', '-qc', 'master', base);
    write(previousPath, 'upstream');
    write('readme', 'upstream');
    const target = commit();
    git('switch', '-q', 'topic');
    const run: GhRunner = async (args, input) => {
        const pr = { id: 'id', state: 'OPEN', number: 1, headRefOid: head, baseRefName: 'master', baseRefOid: base };
        if (args[0] === 'pr') {
            return { code: 0, stdout: JSON.stringify(pr), stderr: '' };
        }
        const { query, variables } = JSON.parse(input!);
        assert.equal(variables.id, pr.id);
        assert.match(query, /baseRef\s*\{\s*target\s*\{\s*oid/);
        assert.match(query, /viewerViewedState/);
        const nodes = [currentPath, 'readme'].map((path) => ({ path, viewerViewedState: 'UNVIEWED' }));
        const files = { nodes, pageInfo: { hasNextPage: false } };
        const data = { node: { baseRef: { target: { oid: target } }, files } };
        return { code: 0, stdout: JSON.stringify({ data }), stderr: '' };
    };
    const lookup = findPullRequest(run);
    const resolved = await resolveBase(root, 'origin/master', run, lookup);
    const report = buildReport(root, { baseRef: resolved.ref });
    assert.equal(report.mergeBase, base);
    const pr = (await lookup).pr!;
    const state = await fetchReviewState(run, pr.id);
    const changes = await new TargetChanges().check(run, pr, report, state);
    assert.deepEqual(changes, new Set(['readme', previousPath]));
});

test('a failed live target lookup leaves Viewed sync available', async () => {
    const files = { nodes: [{ path: 'example', viewerViewedState: 'VIEWED' }], pageInfo: { hasNextPage: false } };
    const data = { node: { files, baseRef: null } };
    const errors = [{ path: ['node', 'baseRef'], message: 'unavailable' }];
    const state = await fetchReviewState(async () => ({ code: 1, stdout: JSON.stringify({ data, errors }), stderr: '' }), 'id');
    assert.equal(state.states.get('example'), 'VIEWED');
    assert.equal(state.targetOid, undefined);
});

test('overlap checks use local commits when possible and never include unrelated or unpushed paths', async (t) => {
    const { root, git, write, commit, stale } = repository(t);
    write('readme', 'master');
    write('local.py', 'master');
    write('unrelated', 'master');
    const target = commit();
    git('switch', '-qc', 'pr', stale);
    write('readme', 'branch');
    write('local.py', 'untracked');
    const report = buildReport(root, { baseRef: target });
    const pr = { id: 'id', number: 1, url: 'url', headRefOid: stale, baseRefName: 'master', baseRefOid: target };
    const state = { states: new Map<string, ViewedState>([['readme', 'UNVIEWED']]), targetOid: target };
    const never: GhRunner = async () => assert.fail('unexpected request');
    const changes = new TargetChanges();
    assert.deepEqual(await changes.check(never, pr, report, state), new Set(['readme']));
    assert.equal((await changes.check(never, pr, report, { ...state, targetOid: stale })).size, 0);
    assert.equal((await changes.check(never, pr, { ...report, baseRef: 'origin/master' }, state)).size, 0);
});

test('remote checks distinguish a changed predecessor, additions, deletions and failed lookups', async (t) => {
    const { root, stale } = repository(t);
    const pr = { id: 'id', number: 1, url: 'url', headRefOid: stale, baseRefName: 'master', baseRefOid: stale };
    const report = buildReport(root, { baseRef: stale });
    report.files = [
        { path: 'a.py', previousPath: 'old.py', category: 'identical' },
        { path: 'b.py', category: 'other' },
        { path: 'c.py', category: 'other' },
        { path: 'local.py', category: 'other' },
    ];
    const states = new Map<string, ViewedState>([
        ['a.py', 'VIEWED'],
        ['b.py', 'UNVIEWED'],
        ['c.py', 'UNVIEWED'],
    ]);
    const state = { states, targetOid: 'a'.repeat(40) };
    const changes = new TargetChanges();
    const old = { oid: 'old' };
    const updated = { oid: 'updated' };
    const run: GhRunner = async (args, input) => {
        assert.deepEqual(args, ['api', 'graphql', '--input', '-']);
        const { query } = JSON.parse(input!);
        assert.ok(query.includes(stale + ':old.py') && query.includes(state.targetOid + ':old.py'));
        assert.doesNotMatch(query, /local\.py|mutation/);
        const baseRepository = { b0: null, t0: null, b1: null, t1: updated, b2: old, t2: null, b3: old, t3: updated };
        return { code: 0, stdout: JSON.stringify({ data: { node: { baseRepository } } }), stderr: '' };
    };
    const expected = new Set(['b.py', 'c.py', 'old.py']);
    assert.deepEqual(await changes.check(run, pr, report, state), expected);
    const never: GhRunner = async () => assert.fail('unexpected request');
    assert.deepEqual(await changes.check(never, pr, report, state), expected);
    state.targetOid = 'b'.repeat(40);
    const partial: GhRunner = async () => ({
        code: 0,
        stdout: '{"data":{"node":{"baseRepository":{"b0":null}}}}',
        stderr: '',
    });
    await assert.rejects(changes.check(partial, pr, report, state), /incomplete/);
    assert.deepEqual(await changes.check(run, pr, report, state), expected);
    for (let i = 0; i < 97; i++) {
        report.files.push({ path: String(i), category: 'other' });
        states.set(String(i), 'UNVIEWED');
    }
    await assert.rejects(changes.check(never, pr, report, state), /too many paths/);
});

test('offline, custom base, unavailable history and a diverged PR head', async (t) => {
    const { root } = repository(t);
    const offline: GhRunner = async () => ({ code: 1, stdout: '', stderr: 'network unavailable' });
    assert.match((await resolveBase(root, 'origin/master', offline)).label, /local/);
    const never: GhRunner = async () => assert.fail('unexpected request');
    assert.equal((await resolveBase(root, 'HEAD', never)).ref, 'HEAD');
    const pr = {
        id: 'id',
        number: 1,
        url: 'url',
        baseRefName: 'master',
        baseRefOid: 'b'.repeat(40),
        headRefOid: 'c'.repeat(40),
    };
    assert.match((await resolveBase(root, 'origin/master', never, Promise.resolve({ pr }))).label, /differs/);
    assert.throws(() => buildReport(root, { baseRef: 'unknown-branch' }));
});

test('dated replacements keep their comparison status when the previous version is deleted', () => {
    const file = 'snapshots/wb/2025-01-01/prices.csv.dvc';
    const previousPath = 'snapshots/wb/2024-01-01/prices.csv.dvc';
    const replacement = { path: file, previousPath, replacesDeleted: true };
    assert.equal(statusOf({ ...replacement, category: 'meaningful' }), 'Updated');
    assert.equal(statusOf({ ...replacement, category: 'noiseOnly' }), 'Trivial changes');
    assert.equal(statusOf({ ...replacement, category: 'identical' }), 'Unchanged');
    assert.equal(statusOf({ path: file, category: 'noPrevious' }), 'New');
    assert.equal(statusOf({ path: previousPath, category: 'missingInNew' }), 'Deleted');
    assert.equal(statusOf({ path: 'docs/guide.md', category: 'other', gitStatus: 'A' }), 'New');
    assert.equal(statusOf({ path: 'docs/guide.md', category: 'other', gitStatus: 'D' }), 'Deleted');
    assert.equal(statusOf({ path: 'dag/food.yml', category: 'dag', gitStatus: 'M' }), 'Updated');
});

test('the CLI lists each section and status in review order', () => {
    const garden = 'etl/steps/data/garden/wb/';
    const files: FileReport[] = [
        { path: 'dag/archive/agriculture.yml', category: 'dagArchive', gitStatus: 'A' },
        { path: 'docs/analyses/food/index.md', category: 'other' },
        { path: garden + '2025-01-01/prices.py', category: 'identical' },
        { path: garden + '2025-01-01/sources.py', category: 'noPrevious' },
        { path: garden + '2024-01-01/prices.meta.yml', category: 'missingInNew' },
        { path: garden + 'latest/food.py', category: 'other', gitStatus: 'M' },
        { path: 'snapshots/wb/latest/prices.csv.dvc', category: 'noiseOnly' },
        { path: 'docs/how-to.md', category: 'other' },
        { path: 'apps/test.py', category: 'other' },
        { path: 'etl/paths.py', category: 'other' },
        { path: 'dag/agriculture.yml', category: 'dag' },
    ];
    const groups = reviewGroups(files);
    assert.deepEqual(
        groups.map((g) => [g.section, g.status, needsReview(g.files[0])]),
        [
            ['Snapshot', 'Trivial changes', false],
            ['Garden', 'Updated', true],
            ['Garden', 'New', true],
            ['Garden', 'Deleted', true],
            ['Garden', 'Unchanged', false],
            ['DAG', 'Updated', true],
            ['DAG', 'Archived', false],
            ['Analyses', 'Updated', true],
            ['ETL core', 'Updated', true],
            ['Tools', 'Updated', true],
            ['Docs', 'Updated', true],
        ]
    );
    const shown = groups.flatMap((g) => g.files);
    assert.deepEqual(shown.map((f) => f.path).sort(), files.map((f) => f.path).sort());
    assert.equal(sectionOf('etl/steps/data/meadow/ns/latest/foo.py'), 'Meadow');
    assert.equal(sectionOf('etl/steps/data/grapher/ns/latest/foo.py'), 'Grapher');
    assert.equal(sectionOf('etl/steps/viz/chart/foo.py'), 'Viz');
    assert.equal(sectionOf('etl/steps/export/foo.py'), 'Export');
    assert.equal(sectionOf('etl/steps/data/external/ns/latest/foo.py'), 'External');
    assert.equal(sectionOf('etl/steps/data/open_numbers/ns/latest/foo.py'), 'Open Numbers');
    assert.equal(sectionOf('.claude/skills/update-dataset/SKILL.md'), 'Tools');
    assert.equal(sectionOf('vscode_extensions/compare-previous-version/README.md'), 'Tools');
    assert.equal(sectionOf('lib/catalog/tests/test.py'), 'ETL core');
    assert.equal(sectionOf('README.md'), 'Docs');
    assert.deepEqual(reviewGroups([]), []);
});

test('one section per channel, with only change types between the channel and files', () => {
    const garden = 'etl/steps/data/garden/wb/';
    const updated: FileReport = { path: garden + '2025-01-01/prices.py', category: 'meaningful' };
    const added: FileReport = { path: garden + '2025-01-01/more.py', category: 'noPrevious' };
    const same: FileReport = { path: garden + '2025-01-01/same.py', category: 'identical' };
    const dropped: FileReport = { path: garden + '2024-01-01/prices.meta.yml', category: 'missingInNew' };
    const tool: FileReport = { path: 'scripts/test/helpers/prices.py', category: 'other' };
    const root: FileReport = { path: 'Makefile', category: 'other' };
    assert.deepEqual(reviewSections([root, tool, dropped, added, same, updated]), [
        {
            section: 'Garden',
            expanded: true,
            groups: [
                { status: 'Updated', expanded: true, files: [updated] },
                { status: 'New', expanded: true, files: [added] },
                { status: 'Deleted', expanded: true, files: [dropped] },
                { status: 'Unchanged', expanded: false, files: [same] },
            ],
        },
        {
            section: 'Tools',
            expanded: true,
            groups: [{ status: 'Updated', expanded: true, files: [root, tool] }],
        },
    ]);
    assert.deepEqual(reviewSections([]), []);
});

test('a single status keeps its own row, including when a channel has only deletions', () => {
    const deleted: FileReport = { path: 'dag/old.yml', category: 'other', gitStatus: 'D' };
    assert.deepEqual(reviewSections([deleted]), [
        { section: 'DAG', expanded: true, groups: [{ status: 'Deleted', expanded: true, files: [deleted] }] },
    ]);
    assert.ok(needsReview(deleted));
});

test('routine changes start collapsed, while warnings stay in the review queue', () => {
    const sections = reviewSections([
        { path: 'snapshots/wb/prices.py', category: 'identical' },
        { path: 'snapshots/wb/prices.csv.dvc', category: 'noiseOnly' },
        { path: 'dag/archive/food.yml', category: 'dagArchive', gitStatus: 'D' },
        { path: 'legacy/analysis.ipynb', category: 'identical', warning: 'New notebooks belong in docs/analyses/.' },
    ]);
    assert.deepEqual(
        sections.map(({ section, expanded, groups }) => [section, expanded, groups.map((g) => [g.status, g.expanded])]),
        [
            ['Snapshot', false, [['Trivial changes', false], ['Unchanged', false]]],
            ['DAG', false, [['Archived', false]]],
            ['Tools', true, [['Updated', true]]],
        ]
    );
});

function notebook(run: number) {
    return {
        nbformat: 4,
        nbformat_minor: 2,
        metadata: {},
        cells: [
            {
                cell_type: 'code',
                source: ['1 + 1'],
                execution_count: run,
                metadata: {
                    execution: { 'iopub.status.busy': '2026-03-01T10:00:0' + run + 'Z' },
                    ExecuteTime: { end_time: '2026-03-01T10:00:0' + run + 'Z' },
                },
                outputs: [
                    {
                        output_type: 'execute_result',
                        execution_count: run,
                        metadata: {},
                        data: { 'text/plain': '2', 'image/png': 'abc', 'application/json': { execution_count: 7 } },
                    },
                ],
            },
            { cell_type: 'markdown', metadata: {}, source: ['A note'] },
        ],
    };
}

test('notebook rules only hide known execution fields, including execute_result counts', () => {
    const before = JSON.stringify(notebook(1));
    const after = JSON.stringify(notebook(2));
    const rules = new Set(ALL_RULE_IDS);
    const comparison = compareNotebooks(before, after, rules)!;
    assert.deepEqual(comparison.changes, { trivial: true, sourceChanged: false, outputsChanged: false });
    assert.deepEqual(comparison.old, comparison.current);
    for (const disabled of ['notebook-execution-count', 'notebook-execution-time']) {
        assert.equal(
            compareNotebooks(before, after, new Set(ALL_RULE_IDS.filter((r) => r !== disabled)))!.changes.trivial,
            false
        );
    }
    const withoutTimes = notebook(2);
    withoutTimes.cells[0].metadata = {};
    assert.equal(compareNotebooks(before, JSON.stringify(withoutTimes), rules)!.changes.trivial, true);
    for (const field of ['custom', 'execution_count']) {
        const document = notebook(2);
        Object.assign(document.cells[0].metadata.execution!, { [field]: 'important' });
        assert.equal(compareNotebooks(before, JSON.stringify(document), rules)!.changes.trivial, false);
    }
    const badCount = notebook(2);
    Object.assign(badCount.cells[0], { execution_count: 'unknown' });
    assert.equal(compareNotebooks(before, JSON.stringify(badCount), rules)!.changes.trivial, false);
    assert.equal(compareNotebooks(before, before + '\n', rules)!.changes.trivial, false);
    assert.equal(compareNotebooks(before, '{', rules), undefined);
});

test('rerunning alongside edits preserves code, Markdown, figures and output data', () => {
    const before = JSON.stringify(notebook(1));
    const compare = (doc: ReturnType<typeof notebook>) =>
        compareNotebooks(before, JSON.stringify(doc), new Set(ALL_RULE_IDS))!;
    for (const index of [0, 1]) {
        const edited = notebook(2);
        edited.cells[index].source = ['changed'];
        const result = compare(edited);
        assert.deepEqual(result.changes, { trivial: false, sourceChanged: true, outputsChanged: false });
        assert.doesNotMatch(JSON.stringify(result.current), /iopub|"execution_count":2/);
    }
    const withFigure = notebook(2);
    withFigure.cells[0].outputs![0].data['image/png'] = 'updated';
    assert.deepEqual(compare(withFigure).changes, { trivial: false, sourceChanged: false, outputsChanged: true });
    const withData = notebook(2);
    withData.cells[0].outputs![0].data['application/json'].execution_count++;
    assert.equal(compare(withData).changes.outputsChanged, true);
    withData.cells[0].source = ['new code'];
    assert.equal(compare(withData).changes.sourceChanged, true);
});

test('reviewing in-place notebook and snapshot edits uses the base without modifying the checkout', (t) => {
    const { root, git, write, commit } = repository(t);
    const analysis = 'docs/analyses/example/';
    const snapshot = 'snapshots/test/latest/prices.csv.dvc';
    const original = JSON.stringify(notebook(1));
    const rerun = JSON.stringify(notebook(2));
    write(analysis + 'run.ipynb', original);
    write(analysis + 'bad.ipynb', original);
    write('legacy.ipynb', original);
    write(snapshot, 'outs:\n- md5: abc');
    const baseRef = commit();
    write(analysis + 'run.ipynb', rerun);
    write(analysis + 'new.ipynb', original);
    write(analysis + 'bad.ipynb', '{');
    write('legacy.ipynb', rerun);
    write('misplaced.ipynb', original);
    write(snapshot, 'outs:\n- md5: def');
    const status = git('status', '--porcelain');
    const { files } = buildReport(root, { baseRef });
    const groups = reviewGroups(files);
    assert.deepEqual(
        groups.map((g) => [g.section, g.status]),
        [
            ['Snapshot', 'Trivial changes'],
            ['Analyses', 'Updated'],
            ['Analyses', 'New'],
            ['Analyses', 'Trivial changes'],
            ['Tools', 'New'],
            ['Tools', 'Trivial changes'],
        ]
    );
    assert.match(groups[1].files[0].warning!, /parse/);
    assert.equal(groups[3].files[0].notebook?.trivial, true);
    assert.match(groups[4].files[0].warning!, /docs\/analyses/);
    assert.equal(groups[5].files[0].warning, undefined);
    assert.equal(
        buildReport(root, { baseRef, rules: [] }).files.some((f) => f.category === 'noiseOnly'),
        false
    );
    assert.equal(fs.readFileSync(path.join(root, analysis, 'run.ipynb'), 'utf8'), rerun);
    assert.equal(git('status', '--porcelain'), status);
});
