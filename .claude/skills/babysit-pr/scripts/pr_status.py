"""One poll of a PR's review state, as JSON: the head, the checks, the Codex verdict across every channel it answers
on, and the open review threads.

    .venv/bin/python .claude/skills/babysit-pr/scripts/pr_status.py <pr> --since <ISO time> [--trigger-id <comment id>]
        [--repo owid/etl]

`--since` is the round's threshold: the trigger comment's `created_at`, or for an automatic round the time the PR
became reviewable. Only Codex activity after it counts. The verdict reads, in order:
- a findings review (`pulls/<n>/reviews` by the Codex bot, with its `Reviewed commit:` line), or inline comments;
- the Codex Review Summary comment's hidden `codex-review-state` JSON (`running`; `completed` with or without findings,
  and its `commit_sha`);
- a clean-pass issue comment ("Didn't find any major issues"), with its `Reviewed commit:` line;
- a `+1` from the Codex bot on the trigger comment or the PR body, which names no commit (coverage unknown).
An 👀 is reported as a live round, never as a verdict. Every list is paginated, so a long PR's newest items aren't
missed. The threads come from GraphQL with their ids, ready for `resolveReviewThread`.

`verdict` is one of `findings`, `clean`, `running`, `none yet`; `covers` is the commit the verdict names, or null.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys

BOT = "chatgpt-codex-connector"  # REST adds "[bot]"; GraphQL strips it: match the prefix
STATE = re.compile(r"<!--\s*codex-review-state:v1\s*(\{.*?\})\s*-->", re.S)
REVIEWED = re.compile(r"Reviewed commit:\**\s*`?([0-9a-f]{7,40})")
CLEAN = re.compile(r"didn.t find any major issues", re.I)
THREADS = """
query($owner: String!, $name: String!, $number: Int!, $endCursor: String) {
  repository(owner: $owner, name: $name) {
    pullRequest(number: $number) {
      reviewThreads(first: 100, after: $endCursor) {
        pageInfo { hasNextPage endCursor }
        nodes { id isResolved path line comments(first: 1) { nodes { databaseId author { login } createdAt body } } }
      }
    }
  }
}
"""


def gh_json(*args: str):
    result = subprocess.run(["gh", *args], capture_output=True, text=True)
    if result.returncode:
        raise SystemExit(f"gh {' '.join(args[:3])} failed: {result.stderr.strip()[:300]}")
    return json.loads(result.stdout or "null")


def pages(path: str) -> list:
    """Every item of a paginated REST list (`--slurp` collects the pages; `--jq` can't be used with it)."""
    return [item for page in gh_json("api", "--paginate", "--slurp", path) for item in page]


def is_bot(user: dict | None) -> bool:
    return bool(user) and str(user.get("login", "")).startswith(BOT)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("pr", type=int)
    parser.add_argument("--since", required=True, help="the round's threshold (ISO time)")
    parser.add_argument("--trigger-id", help="the `@codex review` comment's id, when the round has one")
    parser.add_argument("--repo", default="owid/etl")
    args = parser.parse_args(argv)
    owner, name = args.repo.split("/")
    base = f"repos/{args.repo}"

    pr = gh_json("api", f"{base}/pulls/{args.pr}")
    checks = subprocess.run(
        ["gh", "pr", "checks", str(args.pr), "-R", args.repo, "--json", "name,state"], capture_output=True, text=True
    )
    reviews = pages(f"{base}/pulls/{args.pr}/reviews")
    inline = pages(f"{base}/pulls/{args.pr}/comments")
    comments = pages(f"{base}/issues/{args.pr}/comments")
    reactions = pages(f"{base}/issues/{args.pr}/reactions")
    if args.trigger_id:
        reactions += pages(f"{base}/issues/comments/{args.trigger_id}/reactions")
    threads = []
    cursor = None
    while True:
        query = [
            "api",
            "graphql",
            "-f",
            f"query={THREADS}",
            "-F",
            f"owner={owner}",
            "-F",
            f"name={name}",
            "-F",
            f"number={args.pr}",
        ]
        data = gh_json(*query, *(["-F", f"endCursor={cursor}"] if cursor else []))
        connection = data["data"]["repository"]["pullRequest"]["reviewThreads"]
        threads += connection["nodes"]
        if not connection["pageInfo"]["hasNextPage"]:
            break
        cursor = connection["pageInfo"]["endCursor"]

    status = summarize(args.since, reviews, inline, comments, reactions)
    status.update(
        head=pr["head"]["sha"],
        checks=json.loads(checks.stdout or "[]") if checks.stdout else f"gh pr checks failed: {checks.stderr.strip()[:200]}",
        open_threads=[
            {"id": t["id"], "comment_id": t["comments"]["nodes"][0]["databaseId"], "path": t["path"], "line": t["line"],
             "author": t["comments"]["nodes"][0]["author"]["login"], "body": t["comments"]["nodes"][0]["body"][:300]}
            for t in threads if not t["isResolved"] and t["comments"]["nodes"]
        ],
    )  # fmt: skip
    print(json.dumps(status, indent=1))
    return 0


def summarize(since: str, reviews: list, inline: list, comments: list, reactions: list) -> dict:
    """The round's verdict from the raw lists (ISO times compare as strings)."""
    new_reviews = [r for r in reviews if is_bot(r.get("user")) and (r.get("submitted_at") or "") > since]
    new_inline = [c for c in inline if is_bot(c.get("user")) and c["created_at"] > since]
    bot_comments = [c for c in comments if is_bot(c.get("user"))]
    summary_state = None
    for c in bot_comments:
        # The summary is edited in place each round: only an edit after the threshold speaks for this round.
        if (c.get("updated_at") or c["created_at"]) <= since:
            continue
        if m := STATE.search(c.get("body") or ""):
            try:
                summary_state = json.loads(m.group(1))
            except json.JSONDecodeError:
                pass
    clean_comments = [c for c in bot_comments if c["created_at"] > since and CLEAN.search(c.get("body") or "")]
    thumbs = [r for r in reactions if is_bot(r.get("user")) and r["content"] == "+1" and r["created_at"] > since]
    eyes = [r for r in reactions if is_bot(r.get("user")) and r["content"] == "eyes"]
    review_state = (summary_state or {}).get("code_review") or {}

    verdict, covers = "none yet", None
    if new_reviews or new_inline:
        verdict = "findings"
        # The newest review names the commit this round covers; older ones belong to earlier rounds since `--since`.
        latest = sorted(new_reviews, key=lambda r: r["submitted_at"], reverse=True)
        covers = next((m.group(1) for r in latest if (m := REVIEWED.search(r.get("body") or ""))), None)
    elif review_state.get("status") == "completed" and review_state.get("has_any_findings") is False:
        verdict, covers = "clean", (summary_state or {}).get("commit_sha") or review_state.get("commit_sha")
    elif clean_comments:
        verdict = "clean"
        covers = next((m.group(1) for c in clean_comments if (m := REVIEWED.search(c.get("body") or ""))), None)
    elif thumbs:
        verdict, covers = "clean", None  # a +1 names no commit
    elif review_state.get("status") == "running" or eyes:
        verdict = "running"
    return {
        "verdict": verdict,
        "covers": covers,
        "reviews": [{"id": r["id"], "submitted_at": r["submitted_at"], "state": r["state"]} for r in new_reviews],
        "inline_comments": len(new_inline),
        "summary_state": summary_state,
        "clean_pass_comments": [c["id"] for c in clean_comments],
        "plus_one": [r["created_at"] for r in thumbs],
        "eyes": bool(eyes),
    }


if __name__ == "__main__":
    sys.exit(main())
