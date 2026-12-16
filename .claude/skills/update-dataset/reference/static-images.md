# Static images built from the dataset

A static image (a PNG in the admin image library, placed in a gdoc) keeps showing the data it was drawn from. A
grapher chart picks up an update on its own; a static image goes stale. This check finds the ones an update
leaves behind, so the updater can offer to refresh them, and to give each one a pipeline so the next update
refreshes it too.

## Find them

The `staging verify` stage runs it, into `static_images.md` and `static_images.json`. To run it again, with another
`--tag` or `--term`, once the new grapher dataset is on staging:

```bash
STAGING=<branch> .venv/bin/python .claude/skills/update-dataset/scripts/find_static_images.py <namespace>/<new_version>/<short_name>
```

It searches the published posts carrying the dataset's topic tags (the tags of the charts that plot its
variables), takes the images they place (by image block or by `{.static-viz}` block), and keeps those whose OCR
text, alt text or filename names the dataset's source. It leaves out
data insights and /latest announcements: they are dated pieces, and their images are not refreshed in place.
`--tag <name>` adds a topic the charts don't carry; `--term <name>` adds a source name the origins don't spell out.

A match is evidence, not proof. Open each image and confirm it plots this dataset before offering anything.

The report says how many pages and images it looked at; "none found" holds only for those. **Images with no readable
text are listed apart, because nothing in them could be matched:** open the ones that look like charts.

**A page that places one of these images may state the same figures in its text,** often without linking any chart, so
the reference sweep can't lead to it. `staging verify` lists those pages: they are read in full in the
referencing-prose audit, and the image and its text are refreshed together.

## Offer, don't refresh

For each image, tell the user where it sits, what it shows, how the update changes it (new years, revised values,
or nothing it shows), and whether a pipeline already rebuilds it (the script's `Pipeline` column). Then ask
whether to refresh it. Refreshing is design work with its own reviews, so it happens only on the user's yes; a
decline is a fine outcome, recorded in the PR's open items with the reason.

When the user wants it refreshed, propose the pipeline as well, so the next update refreshes it without anyone
having to find it again:

| The image is | Pipeline | Then |
|---|---|---|
| a static chart OWID drew (desktop or mobile static template) | a `viz://static` step, with [`/create-static-viz`](../../create-static-viz/SKILL.md) | its DAG entry depends on the dataset, so `etl update --include-usages` carries it forward. It can go in the update's PR |
| grapher's own view finished in Figma, such as a 302-wide guided or pull-chart thumbnail (not a static-viz target, see `create-static-viz/TEMPLATES.md`) | `/owid-staff:create-figma-chart` | nothing in the DAG can carry it, so add a `# NOTE:` to the garden step and a line to the dataset's scheduled-issue body ([step 6d](../SKILL.md)), each naming the image and the skill that rebuilds it |

Follow the owning skill's publishing rules for the upload. An image that shows data the live charts get only at
merge is uploaded after the merge. In a long session, hand the Figma build to a new session with a short handoff
(the view, the template, the slug, the upload rule), since a Figma build adds a lot of context.
