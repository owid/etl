import { strict as assert } from 'node:assert';
import { execFileSync } from 'node:child_process';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { test, TestContext } from 'node:test';
import { findPullRequest, GhRunner, reviewPaths, ViewedState } from '../githubSync';
import { resolveBase } from '../reviewBase';
import { buildReport, checkoutSignature, readGitFile } from '../versionDiff';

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
