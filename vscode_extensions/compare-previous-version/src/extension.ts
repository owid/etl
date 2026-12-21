import * as vscode from 'vscode';
import * as path from 'path';
import { previousOnDisk, PreviousVersions, versionInPath } from './previousVersion';
import { gitRoot, mergeBaseOf } from './versionDiff';
import { gitUri, registerReviewView, shortcutBase } from './reviewView';

// Track diff state per file path
const diffStateMap = new Map<string, { originalUri: vscode.Uri; diffTitle: string }>();

export function activate(context: vscode.ExtensionContext) {
    const disposable = vscode.commands.registerCommand('extension.comparePreviousVersion', async () => {
        const editor = vscode.window.activeTextEditor;
        if (!editor) {
            vscode.window.showErrorMessage('No active editor found!');
            return;
        }

        const currentUri = editor.document.uri;
        const currentFilePath = currentUri.fsPath;

        // Check if this is a diff view we created - if so, toggle back
        if (isDiffViewForOurFile(editor)) {
            // Find the original file from our state map
            const originalData = findOriginalFromDiff(editor);
            if (originalData) {
                // Close current diff and open original file in the same editor group
                const viewColumn = editor.viewColumn;
                await vscode.commands.executeCommand('workbench.action.closeActiveEditor');
                await vscode.window.showTextDocument(originalData.originalUri, { viewColumn });

                // Clean up state
                diffStateMap.delete(originalData.originalUri.fsPath);
                return;
            }
        }

        try {
            const previous = await vscode.window.withProgress(
                { location: vscode.ProgressLocation.Notification, title: 'Finding previous version...' },
                () => previousDocument(currentFilePath)
            );
            if (!previous) {
                vscode.window.showInformationMessage(`No previous version found for "${path.basename(currentFilePath)}".`);
                return;
            }
            const diffTitle = `${path.basename(currentFilePath)}: ${previous.version} ↔ ${versionInPath(currentFilePath)}`;
            await vscode.commands.executeCommand('vscode.diff', previous.uri, currentUri, diffTitle, {
                viewColumn: editor.viewColumn,
            });
            diffStateMap.set(currentFilePath, { originalUri: currentUri, diffTitle });
        } catch (error) {
            vscode.window.showErrorMessage(`Could not compare previous versions: ${error}`);
        }
    });

    context.subscriptions.push(disposable);

    registerReviewView(context);
}

async function previousDocument(current: string) {
    let root: string;
    let ref: string;
    try {
        root = gitRoot(path.dirname(current));
        const base = await shortcutBase(root);
        ref = mergeBaseOf(root, base.ref);
    } catch (error) {
        const local = previousOnDisk(current);
        if (!local) {
            throw error;
        }
        vscode.window.showWarningMessage('No Git base available. Comparing with the previous version on disk.');
        return { uri: vscode.Uri.file(local), version: versionInPath(local) };
    }
    const file = path.relative(root, current).split(path.sep).join('/');
    const oldFile = new PreviousVersions(root, ref, [file]).previous(file);
    return oldFile ? { uri: gitUri(root, ref, oldFile), version: versionInPath(oldFile) } : undefined;
}

function isDiffViewForOurFile(editor: vscode.TextEditor): boolean {
    // Check if this editor's document title matches any of our tracked diff titles
    const tabTitle = vscode.window.tabGroups.activeTabGroup.activeTab?.label || '';

    for (const [_, state] of diffStateMap) {
        if (tabTitle === state.diffTitle) {
            return true;
        }
    }

    return false;
}

function findOriginalFromDiff(editor: vscode.TextEditor): { originalUri: vscode.Uri } | null {
    const tabTitle = vscode.window.tabGroups.activeTabGroup.activeTab?.label || '';

    for (const [filePath, state] of diffStateMap) {
        if (tabTitle === state.diffTitle) {
            return { originalUri: state.originalUri };
        }
    }

    return null;
}

export function deactivate() {}
