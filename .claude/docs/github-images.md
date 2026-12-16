# Adding images to a GitHub comment

`gh` can't upload images. With the Chrome extension, an agent can, through the comment box of the issue or PR. Do it only once the user has said to post the comment.

1. Open the issue or PR in Chrome and check that the comment box is empty, so that no draft of the user's is lost.
2. Add a temporary `<input type="file" multiple>` to the page with `javascript_tool`. The page's own "add files" button opens the system's file picker, which an agent can't use.
3. Find that input and `file_upload` the images to it.
4. Put the input's files in a `DataTransfer`, and dispatch `dragenter`, `dragover` and `drop` on the comment box with it. After a few seconds, GitHub writes one `https://github.com/user-attachments/assets/...` URL per file into the box.
5. Put each URL in an `<img>` tag of the comment's text, with a `width` and an `alt`. Then empty the box and remove the input.
6. Post the comment with `gh issue comment` or `gh pr comment`, using `--body-file`.
7. Reload the page and check that every image loads.

Without the extension, give the user the full path of each image and say where it goes.
