"""List the texts a static viz shows its readers, and say which ones nobody has checked yet.

A static viz is fact-checked once, before it goes to Figma, and then edited: a note is shortened for mobile, a number
rounded, an axis relabeled. This script reads the texts off the SVGs the step emitted, every frame included, and
compares them with the ones recorded at the last check, so a later edit can't go out unchecked.

Usage:
    chart_texts.py <step .py, or its path without the extension>            list, and exit 1 if any is unchecked
    chart_texts.py <step> --record "<who or what checked them>"             record the current texts as checked

It writes the texts to `ai/static-viz-texts/<step name>.txt`, one per line and the unchecked ones first: the file to
give to a fact check. The record sits beside it (`<step name>.checked.json`). `ai/` is not committed, so in a new
checkout every text reads as unchecked, which is the safe answer.

A frame whose text was saved as outlines can't be read, so the script stops and asks for a new render.

It compares words, not data: after a data update, check every text again even if none of them changed.
"""

import argparse
import json
import re
import sys
import xml.etree.ElementTree as ET
from datetime import date
from pathlib import Path

SVG = "{http://www.w3.org/2000/svg}"
XLINK = "{http://www.w3.org/1999/xlink}"
# A word of two letters or more that isn't a unit stuck to a number ("1 in 500", but not "6h 8m").
WORD = re.compile(r"(?<![^\W_])[^\W\d_]{2,}")
# The lines of a wrapped text: `<gid>-line1` continues `<gid>`, and some steps number them `<gid>-1`, `<gid>-2`.
# A tick label ends in its value (`x-tick-label-30`), so it stays on its own.
CONTINUATION = re.compile(r"(?<!tick-label)-(?:line)?\d{1,2}$")
# A glyph of a text saved as outlines (`#DejaVuSans-Bold-44`). A reused marker has no hyphen (`#m1e0d3ffa9e`).
GLYPH_REF = re.compile(r"^#.+-[0-9a-f]{2,6}$")


def frame_texts(svg: Path) -> list[str]:
    """Return the texts of one frame in drawing order, with wrapped lines joined and numbers left out."""
    root = ET.parse(svg).getroot()
    texts: dict[str, list[str]] = {}

    def walk(node: ET.Element, gid: str) -> None:
        gid = node.get("id") or gid
        if node.tag == f"{SVG}text":
            content = re.sub(r"\s+", " ", "".join(node.itertext())).strip()
            if content:
                texts.setdefault(CONTINUATION.sub("", gid), []).append(content)
        for child in node:
            walk(child, gid)

    walk(root, "")
    outlined = any(
        GLYPH_REF.match(node.get("href") or node.get(f"{XLINK}href") or "") for node in root.iter(f"{SVG}use")
    )
    if outlined or not texts:
        sys.exit(
            f"{svg.name}: {'some text is saved as outlines' if outlined else 'no text found'}, so its texts can't be "
            'checked. Set matplotlib.rcParams["svg.fonttype"] = "none" and render the step again.'
        )
    joined = (" ".join(lines) for lines in texts.values())
    return list(dict.fromkeys(text for text in joined if WORD.search(text)))


def step_frames(step: Path) -> dict[str, Path]:
    """Find the SVGs of a step: `<name>.svg` and every `<name>_<frame>.svg`."""
    stem = step.with_suffix("") if step.suffix == ".py" else step
    frames = [
        path for path in [stem.with_suffix(".svg"), *sorted(stem.parent.glob(f"{stem.name}_*.svg"))] if path.is_file()
    ]
    if not frames:
        sys.exit(f"No SVG found for {stem}. Render the step first.")
    script = stem.with_suffix(".py")
    if script.is_file() and any(frame.stat().st_mtime < script.stat().st_mtime for frame in frames):
        print("WARNING: the step is newer than its SVGs. Render it again if it changed since.", file=sys.stderr)
    return {frame.stem: frame for frame in frames}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("step", type=Path)
    parser.add_argument("--record", metavar="HOW", help="record the current texts as checked, and say how")
    parser.add_argument("--out-dir", type=Path, default=Path("ai/static-viz-texts"))
    args = parser.parse_args()

    frames = {name: frame_texts(path) for name, path in step_frames(args.step).items()}
    name = args.step.stem
    record_path = args.out_dir / f"{name}.checked.json"
    record = json.loads(record_path.read_text()) if record_path.is_file() else {"texts": {}}
    checked = {frame: set(texts) for frame, texts in record["texts"].items()}
    # A text checked on one frame is checked on all: the claim is the same wherever it is drawn.
    known = set().union(*checked.values())
    unchecked = list(dict.fromkeys(text for texts in frames.values() for text in texts if text not in known))

    args.out_dir.mkdir(parents=True, exist_ok=True)
    if args.record is not None:
        if not args.record.strip():
            sys.exit("--record needs to say who or what checked the texts.")
        content = {"date": date.today().isoformat(), "how": args.record, "texts": frames}
        record_path.write_text(json.dumps(content, indent=2, ensure_ascii=False) + "\n")
        print(f"Recorded {sum(map(len, frames.values()))} texts in {len(frames)} frame(s) as checked: {record_path}")
        return 0

    every = list(dict.fromkeys(text for texts in frames.values() for text in texts))
    listing = args.out_dir / f"{name}.txt"
    listing.write_text("\n".join([*unchecked, *(text for text in every if text not in unchecked)]) + "\n")
    print(f"Last check: {record['date']}, {record['how']}" if known else "Last check: none on record")
    for frame, texts in frames.items():
        print(f"\n{frame}: {len(texts)} texts")
        for text in texts:
            print(f"  {'UNCHECKED' if text in unchecked else 'ok       '} {text}")
    print(f"\n{len(unchecked)} of {len(every)} texts unchecked. Listed in {listing}")
    return 1 if unchecked else 0


if __name__ == "__main__":
    sys.exit(main())
