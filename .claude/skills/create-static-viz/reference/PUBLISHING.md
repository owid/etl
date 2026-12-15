# Publishing a static viz on the site

Read this at Step 9, items 6 to 9, once the Figma frames are final. A flagship static viz goes on the site as
a **static viz** (Admin → Static viz, `/admin/static-viz/`), not as a bare image. The `{.static-viz}`
gdoc block renders the image like `{.image}` does, and adds a Download button whose modal shows the
description, both image versions and the data link. The admin is behind Cloudflare Access, so a cloud
session cannot reach it: prepare the files and the texts, and the user enters them.

## Ask for each review with the same template

Every review round in Step 9, item 6 (Bertha, the design review, the author, the final review) is asked
for with one comment on the viz's child issue in `owid/owid-issues`, drafted for the user to post. That
repo is private, so naming the colleagues who gave feedback is fine there; never post the comment in
this public repo, where CLAUDE.md's rule on internal context applies. Use this template, filling
the angle brackets and dropping the lines that don't apply. Nothing goes on the site before the final
reviewer approves in a reply. Finalize first ([FINALIZING.md](FINALIZING.md)), then export the PNGs
(section 1).

- **Ask for a written reply, never "a thumbs-up is enough".** A reaction sends the user no
  notification, so an approval given that way is easy to miss.
- **Once the comment is posted, add the reviewer to the issue's assignees**, keeping the existing ones:
  `gh issue edit <number> --repo owid/owid-issues --add-assignee <handle>`.

```markdown
> _Written by Claude <model name> — @<handle> at the wheel._

Hi @<reviewer>!

<The ask, in one or two sentences. Final review: "Here's the <subject> static chart, ready for
publication. Could you take a final look and let us know if it's good to go? We'd mostly like to check
that the chart and its text read well." Earlier rounds: what is ready, and the one to three points you'd
most like their eye on.> Could you reply here when you've had a look, even if it's just to say it's fine?

It includes feedback from <names>. The main changes from <the original | the last version>:
- <change, with the reason when it isn't obvious>
- <change>

<Text on the page that changes with the chart, in one sentence, when there is any (section 4 finds it),
then the table of corrections below the Figma link.>

[Figma](https://www.figma.com/design/<fileKey>/<FileName>?node-id=<desktop frame id>)

**Proposed text corrections**

| Page | Now | Proposed |
|---|---|---|
| [<Topic page or Article>](https://ourworldindata.org/<slug>#:~:text=<the sentence, encoded>) | "<the sentence, as the page has it>" | "<the new sentence>", or Drop it |

**Before (published <year>)**
<img src="<old image>" width="850">

**Desktop**
<img src="<desktop PNG>" width="850">

**Mobile**
<img src="<mobile PNG>" width="360">
```

- **The images stay HTML tags** at those widths, so they render at a set size; GitHub's drag-and-drop
  inserts full-width Markdown images instead. Until the images are uploaded, each `src` is a
  placeholder naming its file (the old image from `scripts/fetch_original_image.py`, the new PNGs from
  section 1). `gh` cannot upload them. With the user's go-ahead to post and the Chrome extension, do it in
  the issue's comment box: add a temporary file input to the page, `file_upload` the PNGs to it, and
  dispatch `dragenter`, `dragover` and `drop` on the box with those files. GitHub writes one
  `user-attachments` URL per file into the box: move each into its tag, empty the box, post with `gh`, and
  check that every image loads. Without the extension, the user drags each file in and moves its URL.
- **Each row of the table links to its own sentence**, highlighted, so the reviewer reads it in place.
  Get the link from the script, which checks that the live page has the sentence:

  ```bash
  .venv/bin/python .claude/skills/create-static-viz/scripts/text_link.py <page url> "<the sentence>"
  ```

  In a topic page's key insight, the link always opens the right slide, but the highlight doesn't always
  show. Drop the table when no text changes.
- **A follow-up after a round** ("Thanks @<reviewer>! I applied your suggestions…") keeps the same
  shape: what changed and anything not applied, with the reason, then the Figma link and the images of
  the new version only, without the before.
- **The same template works outside the issue** (a Slack message to a colleague), with the images
  attached in that order instead of the tags.

## 1. Export and upload the images

- **Export each frame at its family's scale** (`/owid-staff:create-figma-chart` →
  `reference/NODE-MAP.md` → *Export scale per family*: 2× for the 850-wide desktop frames, 3× for
  the 540-wide mobile ones). From a session, use Figma's own exporter, in read-only `use_figma`
  calls of five frames at most (a call returns five images and drops the rest, with only a note in
  the result; check that there is one saved file per frame): per frame, `const bytes = await frame.exportAsync({ format: "PNG", constraint: { type:
  "SCALE", value: <scale> } })`, then `figma.io.write("<frame name>.png", bytes)`. Claude Code saves
  each file and names its path in the result, and nothing is written to the shared file. This is the
  export itself, not a render of it (`/owid-staff:create-figma-chart` → SKILL.md → Step 9 has the
  measurements), and it runs through the Figma connector, so it works in a cloud session too. Save
  the files under the user's `ai/` folder, named after their frames.
- **Upload them in Admin → Images under a filename the library does not hold yet**: each frame's name
  plus `.png` the first time, and the frame's name plus the refresh's date
  (`<frame name>-2027-03-14.png`) when a later refresh finds that taken; if that is taken too, add
  `-2`, `-3` until the upload goes through. The library rejects a duplicate filename, and the old
  file has to stay reachable for anything still pointing at it.
- **Write each image's alt text** (its default alt): what the chart shows, how to read it, and one or
  two values read off the data, not off the render.

## 2. Create the static viz, or update the existing one

**If the step's docstring already records a static viz name, the viz is published: edit that entry**
(Admin → Static viz → its name) rather than creating one. Keep its name, so every `{.static-viz}`
block already pointing at it picks up the change. Set the new images, and revise the description and
data source if the refresh changed them. Then skip section 3, apart from any page still showing an
`{.image}` block. Sections 3 and 4 find a `{.static-viz}` block through the images the entry holds,
so give both commands the new filenames as well as the old ones: once the entry is saved, only the
new ones lead to it. Otherwise create the entry:

| Field | What goes in |
|---|---|
| Name | The desktop frame's slug, made valid: lowercase letters and single hyphens only, so drop any digits with the hyphen next to them (a year or a count: `poverty-2025-update` → `poverty-update`) and turn underscores into hyphens. It must be unique: if another static viz holds it, add a word that tells the two apart. The site saves downloads as `<name>-desktop.png` and `<name>-mobile.png`, so the name itself carries no `-desktop` or `-mobile`. |
| Desktop image | The desktop PNG. |
| Mobile image | The mobile PNG, when the viz has a mobile frame. |
| Description | Markdown, shown publicly under "How this visualization was made". Say where the data comes from, linking each product; what is plotted, and any quantity derived from it; the processing a reader can see on the chart (a join between two products, interpolation, values shown selectively); and how it was made, linking the step on GitHub `master` and saying the design was finished in Figma. Follow `.claude/rules/plain-writing.md`. |
| Data source | A Grapher slug when a Grapher chart shows the same data: the modal then offers that chart's CSV and links to it. Otherwise one URL, the producer's own page for the dataset; link any further sources in the description. Our catalog publishes garden tables as feather only, which is no use to a reader. |

## 3. Swap the block in every gdoc that shows the old image

The same viz is often in the library under more than one name: an older version, a copy re-uploaded
as `-v2` or `-new`, a mobile file. The static viz report (the artifact Step 9 links) merges those into
one row, and its filenames for the viz (`all_filenames` in the report's CSV) are the ones to search.
List the pages, with the links to open each one, by running `/find-chart-references` on all of them:

```bash
STAGING=<any live staging server> .venv/bin/python \
  .claude/skills/find-chart-references/scripts/find_references.py \
  --image-filenames <every filename of the viz, comma-separated> --host https://ourworldindata.org \
  --markdown ai/<slug>_image_references.md
```

A staging server's database is a recent copy of production's. `--host` points the page links at the
live site; the admin preview links still open that staging server, so hand on the Google Doc and
page links. A filename the library does not hold is reported as a coverage gap, never as unused.
Give the user the Google Doc and published-page links for every article and topic page. A row whose
context says `featured image` holds the image in the gdoc's `featured-image:` front matter, not in a
body block: point that field at the new upload, which for a thumbnail-sized slot is the viz's own
thumbnail export rather than the chart PNG, and leave the body alone. For a
fragment, say which FAQ holds the image and whether a published data page shows it. For every
`image block` row in an article or topic page, replace

```archie
{.image}
filename: <old filename>
{}
```

with

```archie
{.static-viz}
name: <static viz name>
{}
```

keeping any `size`, `hasOutline` and `caption` the old block set. A `static-viz block` row already
shows the static viz built on the image and picks up its new images by name: it needs no swap, only
the text check below. Omitted, `size` is `wide` and the
outline is drawn, the same as an `{.image}` block. A fragment (a data page's FAQ or text, such as
`gcp-faqs`) keeps an `{.image}` block, repointed to the new filename with the mobile file as its
`smallFilename`, until a `{.static-viz}` block is confirmed to render there. An article needs its
author's agreement before the swap (Step 9, item 3).

Then record the static viz's name in the step's docstring, beside the frames' slugs, so the next
refresh updates the same entry rather than creating a second one.

## 4. Check the text around it

The paragraphs beside the image describe the old chart, and the swap puts the new one under them. Read
them against the new frames before the swap goes live. For each gdoc that shows the image, or a
`{.static-viz}` block of the static viz built on it,
`scripts/image_context.py <every filename of the viz>` prints its title, its Google Doc and page links,
and the blocks just before and after each placement. Check every sentence that describes the chart:

- **What it says the chart shows:** its subject, its range, and any word the new title or subtitle
  dropped on purpose ("healthy", "global"). The step's docstring records why each was dropped.
- **The marks it names** ("the thick line", "the ribbons", "the dotted line"): does the new frame
  still draw them, and under the same name?
- **Every number or comparison read off the chart:** recompute it from the step's data.
- **The sources it credits**, against the viz's data source.
- **Any mention of the scripts behind the chart**, in the text or an endnote. The `{.static-viz}` block
  shows the data source and links the code, so propose dropping the mention rather than updating its link.

**A proposed sentence is a new claim, so it gets the chart's own check** ([FINALIZING.md](FINALIZING.md),
items 3 and 4) before anyone sees it. Changing only the years in the old sentence keeps whatever else was
wrong with it: check what the data counts (births, deaths, people) and how it assigns them to a year.

As in `/update-dataset`'s referencing-prose audit, never edit published prose yourself, since it
belongs to its author. Report each finding with its page and Doc links, the page link opening on the
highlighted sentence (`scripts/text_link.py`), the current sentence and a
proposed one, and repeat the unsettled ones in every reply until the user decides. The text and the
image go live together, because a new image under an uncorrected description reads as an error. A
fragment that no published data page shows is low priority, but its text gets the same read when it
is repointed.

## 5. Announce it in #data-updates-comms

Once the pages show the new viz and their text matches it, announce it. **When the refresh brought
new data**, the dataset update's post is the announcement (`/update-dataset` hands it to
`/draft-data-update-slack-post`): name the viz among the charts it affected in the form in its
thread, and attach the images below to its main post. **When the data is the same**, the refresh is a redesign, and the form's dataset fields have
nothing to say: draft a short message instead, at `ai/<slug>_slack_announcement.md`, comparing the
old version with the new one. A brand-new viz replaces nothing: its message has the same shape, with
the bullets on what the chart shows and only the new images attached.

- **One opening sentence, in bold, on a line of its own** with a blank line after it (`**…**`: a
  single `*…*` shows as italic once pasted): what was done, such as "We refreshed our static chart
  of …". Keep links out of it.
- **A paragraph** naming the pages that show it, linked, and the data it uses, unchanged, ending by
  introducing the images ("Old version first, then the new desktop and mobile ones:", or "then the
  new one:" for a viz with no mobile frame).
- **Three or four bullets** right under it, on what changed between the two versions: the layout,
  the encoding, the labels, a title word dropped and why. Take them from the step's docstring, and
  read any number off the step's data.
- **One sentence right under the bullets:** it is published as a static viz (downloads and data
  link), and the text around it was revised.
- **After a blank line, thanks** to the people who reviewed it, by first name (the Step 9 review
  chain), for the user to adjust.
- **The images, attached before then after:** for a refresh, the published image it replaces
  (`.venv/bin/python .claude/skills/create-static-viz/scripts/fetch_original_image.py <old filename>`);
  then, for any viz, the new desktop PNG from section 1, and the mobile one when the viz has a mobile
  frame. Gather them in one folder under `ai/` and list them, in that order, above the message.

With the Slack connector, save it as a draft (`slack_send_message_draft`), whose Markdown renders
named links (a Markdown link on the page's name) and `**bold**`, with the attribution line first.
First search #data-updates-comms for a message about the viz: the user may have posted one already.
If one is there, save the draft in the user's DM with themselves, never in the channel, and tell
them the viz is already announced, with the post's link: the draft is there to compare or edit the
post with, not to send again. If the channel already holds a draft (the call fails with
`attached_draft_exists`, since a channel holds one), save it in their DM too, so it never lands on
top of theirs, and tell them to copy it from there into #data-updates-comms. Otherwise save it in
the channel. In the channel, they attach the images and send it. Never send
it yourself, since images cannot be added to a sent message. Without the connector, hand over the
text to paste: Slack's message box renders neither `<url|text>` nor Markdown links, so write each
link as the page's name followed by its bare URL in parentheses, and use `•` bullets.
