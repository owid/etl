import { createHash } from 'node:crypto';
import * as fs from 'node:fs';
import * as path from 'node:path';
import * as vscode from 'vscode';
import { compareNotebooks } from './notebooks';
import { FileReport, readGitFile, ReviewReport } from './versionDiff';

const SCHEME = 'owid-review-notebook';

/** The native notebook diff requires a file system on both sides. Only expose explicit read-only review copies. */
export class NotebookView {
    private readonly files = new Map<string, Buffer>();

    constructor(context: vscode.ExtensionContext) {
        const events = new vscode.EventEmitter<vscode.FileChangeEvent[]>();
        const denied = () => {
            throw vscode.FileSystemError.NoPermissions();
        };
        const read = (uri: vscode.Uri) => {
            const bytes = this.files.get(uri.path);
            if (!bytes) {
                throw vscode.FileSystemError.FileNotFound(uri);
            }
            return bytes;
        };
        const release = ({ uri }: vscode.NotebookDocument | vscode.TextDocument) => {
            if (uri.scheme === SCHEME) {
                this.files.delete(uri.path);
            }
        };
        context.subscriptions.push(
            events,
            vscode.workspace.registerFileSystemProvider(
                SCHEME,
                {
                    onDidChangeFile: events.event,
                    watch: () => new vscode.Disposable(() => {}),
                    stat: (uri) => ({ type: vscode.FileType.File, ctime: 0, mtime: 0, size: read(uri).length }),
                    readFile: read,
                    readDirectory: () => [],
                    writeFile: denied,
                    createDirectory: denied,
                    delete: denied,
                    rename: denied,
                },
                { isReadonly: true }
            ),
            vscode.workspace.onDidCloseNotebookDocument(release),
            vscode.workspace.onDidCloseTextDocument(release)
        );
    }

    private copy(name: string, text: string): vscode.Uri {
        const id = createHash('sha256').update(text).digest('hex');
        const uri = vscode.Uri.from({ scheme: SCHEME, path: `/${id}/${name}` });
        this.files.set(uri.path, Buffer.from(text));
        return uri;
    }

    async open(report: ReviewReport, file: FileReport, rules: Set<string>): Promise<void> {
        const current = vscode.Uri.file(path.join(report.root, file.path));
        const name = path.basename(file.path);
        if (file.gitStatus === 'A') {
            await vscode.commands.executeCommand('vscode.open', current);
            return;
        }

        const before = readGitFile(report.root, report.mergeBase, file.previousPath ?? file.path);
        if (file.gitStatus === 'D' || file.category === 'missingInNew') {
            await vscode.commands.executeCommand('vscode.open', this.copy(name, before));
            return;
        }
        const after = fs.readFileSync(current.fsPath, 'utf8');
        const result = compareNotebooks(before, after, rules);
        // Use the native diff for cells and outputs. A JSON diff makes metadata, formatting, run-only
        // changes and parse errors inspectable even when the notebook editor would show an empty diff.
        const cells = result && (result.changes.sourceChanged || result.changes.outputsChanged);
        const displayName = cells || before === after ? name : name + '.json';
        const filtered = result && !result.changes.trivial && !result.formattingOnly;
        const left = this.copy(displayName, filtered ? JSON.stringify(result.old, null, 1) : before);
        const right = this.copy(displayName, filtered ? JSON.stringify(result.current, null, 1) : after);
        const title = `${name} · ${file.previousVersion ?? report.mergeBase.slice(0, 10)} ↔ working tree`;
        await vscode.commands.executeCommand('vscode.diff', left, right, title);
    }
}
