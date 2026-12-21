"""Rewrite a dataset's block in a DAG file: the nested form (`nest`, run by `bump --apply`), and the new version in the
old one's slot (`replace_old`, run by `archive --apply`).

Both work on the file's text, so the other datasets' lines stay byte for byte, and comments travel with the step they
belong to. The result is checked before it is returned: the steps and their dependencies must be the same as before
(minus the old version's, for `replace_old`). Anything the functions can't do safely raises `DagEditError`, and the
caller leaves the file as it was.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass, field

from pipeline_overview import step_key

# A line that declares or lists a step: `data://a/b:`, `- data://a/b`, `data://a/b: []`, with an optional comment.
STEP_LINE = re.compile(
    r"^(?P<indent> *)(?P<dash>- )?(?P<step>[\w-]+://[^\s#]+?)(?P<colon>:)?(?P<empty> \[\])?(?P<comment>\s+#.*)?\s*$"
)


class DagEditError(Exception):
    """The block can't be rewritten safely: the message says what to do by hand."""


@dataclass
class Node:
    step: str
    declared: bool = False  # it has its own key, so its dependencies are listed here
    above: list[str] = field(default_factory=list)  # the comments above it, without their indent
    comment: str = ""  # the comment at the end of its line
    children: list[Node] = field(default_factory=list)

    def walk(self):
        yield self
        for child in self.children:
            yield from child.walk()


@dataclass
class Entry:
    """A top-level step of the file, with the blank lines and comments above it (`lead`) and its own lines."""

    lead: list[str]
    lines: list[str]
    step: str
    node: Node | None = None  # set once the entry was rewritten; its `lines` are then out of date

    def tree(self) -> Node:
        return self.node or parse_block(self.lines)

    def text(self) -> list[str]:
        return self.lead + (render(self.node) if self.node else self.lines)


def own_steps(run: dict, version: str) -> Callable[[str], bool]:
    """Whether a step is one of the run's dataset at `version`: its data steps, or a snapshot `etl update` versions with
    it, which can have another name."""
    names = {run["short_name"]} | {s.rsplit("/", 1)[-1].split(".")[0] for s in run.get("snapshots", [])}

    def own(step: str) -> bool:
        key = step_key(step)
        return bool(key) and key[:2] == (run["namespace"], version) and key[2] in names

    return own


def split(text: str) -> tuple[list[str], list[Entry], list[str]]:
    """The file's lines up to `steps:`, its top-level entries, and the rest (what follows the last step)."""
    lines = text.splitlines()
    start = next((i for i, line in enumerate(lines) if re.match(r"steps:\s*(#.*)?$", line)), None)
    if start is None:
        raise DagEditError("the file has no `steps:` section")
    end = next(
        (i for i in range(start + 1, len(lines)) if re.match(r"\S", lines[i]) and lines[i][0] != "#"), len(lines)
    )
    entries: list[Entry] = []
    lead: list[str] = []
    for line in lines[start + 1 : end]:
        m = STEP_LINE.match(line)
        if m and not m["dash"] and len(m["indent"]) == 2:
            if not m["colon"]:
                raise DagEditError(f"can't read this line: {line.strip()}")
            entries.append(Entry(lead, [line], m["step"]))
            lead = []
        elif entries and line.strip() and len(line) - len(line.lstrip()) > 2:
            # A comment between two dependencies belongs to the entry, with any blank line before it.
            entries[-1].lines += lead + [line]
            lead = []
        else:
            lead.append(line)
    return lines[: start + 1], entries, lead + lines[end:]


def parse_block(lines: list[str]) -> Node:
    root: Node | None = None
    stack: list[tuple[int, Node]] = []
    above: list[str] = []
    for line in lines:
        if not line.strip():
            continue
        if line.lstrip().startswith("#"):
            above.append(line.strip())
            continue
        m = STEP_LINE.match(line)
        if not m:
            raise DagEditError(f"can't read this line: {line.strip()}")
        node = Node(m["step"], bool(m["colon"]), above, (m["comment"] or "").strip())
        above = []
        indent = len(m["indent"])
        while stack and stack[-1][0] >= indent:
            stack.pop()
        if root is None:
            root = node
        elif stack:
            stack[-1][1].children.append(node)
        else:
            raise DagEditError(f"can't tell what this line belongs to: {line.strip()}")
        stack.append((indent, node))
    if root is None or above:
        raise DagEditError(f"can't place this comment: {above[0] if above else 'empty block'}")
    return root


def render(node: Node, indent: int = 2, dash: str = "") -> list[str]:
    pad = " " * indent
    lines = [pad + comment for comment in node.above]
    empty = " []" if node.declared and not node.children else ""
    lines.append(
        f"{pad}{dash}{node.step}{':' if node.declared else ''}{empty}{'  ' + node.comment if node.comment else ''}"
    )
    for child in node.children:
        lines += render(child, indent + 2, "- ")
    return lines


def join(head: list[str], entries: list[Entry], tail: list[str]) -> str:
    lines = head + [line for entry in entries for line in entry.text()] + tail
    return "\n".join(lines).rstrip("\n") + "\n"


def graph_of(text: str) -> dict[str, set[str]]:
    from etl.dag_helpers import parse_dag_yaml_text

    return {step: set(deps) for step, deps in parse_dag_yaml_text(text).items()}


def nest(text: str, own: Callable[[str], bool]) -> str:
    """The file with the top-level entries of `own` steps folded into the ones that depend on them."""
    head, entries, tail = split(text)
    entries = fold(entries, own)
    result = join(head, entries, tail)
    if graph_of(result) != graph_of(text):
        raise DagEditError("the nested form didn't give the same DAG")
    return result


def fold(entries: list[Entry], own: Callable[[str], bool]) -> list[Entry]:
    mine = {entry.step: entry for entry in entries if own(entry.step)}
    if len(mine) < 2:
        return entries
    trees = {step: entry.tree() for step, entry in mine.items()}
    first = next(iter(mine.values()))
    placed: set[str] = set()

    def place(node: Node) -> None:
        for child in node.children:
            if not child.declared and child.step in trees and child.step not in placed:
                placed.add(child.step)
                source = trees[child.step]
                # The section's comment, above the first entry, stays at the top of the block.
                own_lead = [] if mine[child.step] is first else comments(mine[child.step].lead)
                child.above += own_lead + source.above
                child.comment = child.comment or source.comment
                child.declared, child.children = True, source.children
            place(child)

    used = {node.step for tree in trees.values() for child in tree.children for node in child.walk()}
    heads = [step for step in mine if step not in used]
    for step in heads:
        place(trees[step])
    if set(heads) | placed != set(mine):
        raise DagEditError("the new steps depend on each other in a circle")
    merged = []
    for entry in entries:
        if entry.step not in mine:
            merged.append(entry)
        elif entry is first:
            for i, step in enumerate(heads):
                lead = first.lead if i == 0 else mine[step].lead
                if i == 0 and mine[step] is not first:
                    lead = lead + [f"  {c}" for c in comments(mine[step].lead) if c not in comments(first.lead)]
                merged.append(Entry(lead, [], step, trees[step]))
    return merged


def comments(lines: list[str]) -> list[str]:
    return [line.strip() for line in lines if line.strip()]


def replace_old(text: str, old: Callable[[str], bool], new: Callable[[str], bool]) -> tuple[str, list[str]]:
    """The file without the `old` steps and with the block of the `new` ones in their slot, and what to check by hand.

    A step of another dataset that only the old block declared (an input chain written inline) is declared again where
    the new block lists it."""
    head, entries, tail = split(text)
    entries = fold(entries, new)
    going = [entry for entry in entries if old(entry.step)]
    coming = [entry for entry in entries if new(entry.step)]
    if not going:
        raise DagEditError("no top-level entry of the old version in this file")
    if not coming:
        raise DagEditError("the new version's steps aren't in the old version's DAG file")
    for entry in entries:
        if entry not in going and any(old(n.step) and n.declared for n in parse_or_none(entry)):
            raise DagEditError(f"an old step is declared inside {entry.step}: edit that block by hand")

    notes: list[str] = []
    for entry in coming:
        entry.node = entry.tree()
    keep_layout(coming, going)
    new_nodes = [node for entry in coming for node in entry.node.walk()]
    still_declared = {n.step for e in entries if e not in going for n in parse_or_none(e) if n.declared}
    for lost in orphans(going, old):
        if lost.step in still_declared:
            continue
        twin = next((n for n in new_nodes if n.step == lost.step), None)
        if twin:
            twin.declared, twin.children = True, lost.children
            still_declared |= {n.step for n in lost.walk() if n.declared}
            notes.append(f"declared {lost.step} again in the new block: only the old one declared it")
        else:
            raise DagEditError(
                f"only the old block declares {lost.step}, and the new version doesn't use it: give it an entry of its "
                "own if another dataset reads it, or delete its lines from the old block"
            )

    slot = entries.index(going[0])
    # `etl update` copies the comments above the old steps, so most of these are in the file already.
    words = lambda comment: re.sub(r"[#\s]+", " ", comment).strip()  # noqa: E731
    kept = {"", *(words(c) for e in entries if e not in coming for c in comments(e.lead))}
    for i, entry in enumerate(coming):
        extra = [f"  {c}" for c in comments(entry.lead) if words(c) not in kept]
        entry.lead = going[0].lead + extra if i == 0 else extra
    order = entries[:slot] + coming + entries[slot + 1 :]
    seen: set[int] = set()
    final = []
    for entry in order:
        if entry not in going and id(entry) not in seen:
            seen.add(id(entry))
            final.append(entry)
    result = join(head, final, tail)

    written = {c for entry in coming for c in comments(entry.text())}
    for entry in going:
        for comment in comments([*entry.lead, *entry.lines]):
            text_of = comment[comment.index("#") :] if "#" in comment else ""
            if text_of and not any(text_of in c for c in written):
                notes.append(
                    f"this comment of the old block isn't in the new one; copy it if it still holds: {text_of}"
                )

    before, after = graph_of(text), graph_of(result)
    expected = {step: deps for step, deps in before.items() if not old(step)}
    if after != expected:
        raise DagEditError("the result isn't the same DAG without the old version")
    return result, notes


def keep_layout(coming: list[Entry], going: list[Entry]) -> None:
    """Give the new block the old one's order of dependencies and its comments, so the diff shows only what changed."""
    unversioned = lambda step: re.sub(r"/(?:\d{4}-\d{2}-\d{2}|\d{4}|latest)/", "/*/", step)  # noqa: E731
    olds: dict[str, Node] = {}
    for entry in going:
        root = entry.tree()
        for node in root.walk():
            # A step is listed in several places in the flat form; the place that declares it has its dependencies.
            if unversioned(node.step) not in olds or node.declared:
                olds[unversioned(node.step)] = node
    for entry in coming:
        for node in entry.node.walk():
            twin = olds.get(unversioned(node.step))
            if twin is None:
                continue
            if node is not entry.node:  # above the block's own step is the section's comment, which stays in the slot
                node.above = node.above or list(twin.above)
            node.comment = node.comment or twin.comment
            places = {unversioned(child.step): i for i, child in enumerate(twin.children)}
            node.children.sort(key=lambda child: places.get(unversioned(child.step), len(places)))


def parse_or_none(entry: Entry) -> list[Node]:
    """The nodes of an entry, or none when it has a line this module doesn't read (another dataset's, left alone)."""
    try:
        return list(entry.tree().walk())
    except DagEditError:
        return []


def orphans(going: list[Entry], old: Callable[[str], bool]) -> list[Node]:
    """The steps of other datasets that the old entries declare, outermost first."""
    found: list[Node] = []

    def look(node: Node) -> None:
        for child in node.children:
            if child.declared and not old(child.step):
                found.append(child)
            else:
                look(child)

    for entry in going:
        look(entry.tree())
    return found


def readers(dag: dict[str, set[str]], old: Callable[[str], bool]) -> list[tuple[str, str]]:
    """Active steps outside the old version that still depend on it."""
    return sorted((step, dep) for step, deps in dag.items() if not old(step) for dep in deps if old(dep))
