# Session management

Session management lets a user rename the current conversation, create a separate draft, explicitly transfer the running model and capture, switch between sessions, and permanently delete a session only after confirmation.

## Sub-features

- `session-rename` updates both the title field and session list.
- `session-create` creates an idle draft without interrupting the current paused record.
- `session-handoff` starts a new session explicitly and idles the previous one.
- `session-delete` deletes through a confirmation dialog and selects another session.

## How to get to it (user POV)

- Edit the session name in the top title field and press Enter.
- Choose `新同传` in the left sidebar.
- Use the bottom `开始` control to start the selected draft.
- Open `会话信息`, choose `删除整个会话`, then confirm with `永久删除`.

## Driving it with Playwright browser_acceptance

Preconditions:

- The seeded session has produced cues and is paused.
- Its current title is `秋季发布会 · 双语同传`.

- **Rename.** Run `await page.locator("#sessionTitle").fill("产品验收 · 声译")`, wait for the title request with `page.waitForResponse(...)`, then press Enter. Require HTTP 200 and wait for `.session-item-title` to equal `产品验收 · 声译`.
- **Create.** Before the first page load, route `/api/default-config` through a response that removes `playback` and adds `latency_mode: "balanced"`. This simulates a stale cached configuration. Run `await page.locator("#newSession").click()`. Require the create response to be HTTP 200. Inspect its request body and require `playback` without `latency_mode`. Wait for `#sessionTotal == "02"`, then read the new ID from `localStorage.voicelive.session`. The new session API state is `idle` and the original remains `paused`.
- **Explicit handoff.** Run `await page.locator("#playToggle").click()`. Poll until the new session is `running`; the original session becomes `idle`, proving that creating the draft alone did not transfer capture.
- **Delete.** For each disposable session, open `#openInfo`, click `#deleteCurrent`, wait for `#deleteModal:not([hidden])`, then click `#confirmDelete`. Wait for the modal to hide and the selected localStorage session ID to change.
- **Confirm remaining state.** After deleting the two disposable sessions, wait for `#sessionTotal == "01"`; `#sessionTitle` contains `产品验收 · 声译`. Refresh later confirms that this remaining session and its cues persist.

## Gotchas

- Creating a session is intentionally non-destructive; do not treat the new draft as proof that capture transferred.
- Rename commits on change/Enter, not on each keystroke. Wait for the actual title response.
- Deletion is destructive even in the isolated runtime. Never run this recipe against the user's normal runtime.
- Do not close the modal with `#cancelDelete` when the proof requires deletion; only `#confirmDelete` exercises the destructive path.
