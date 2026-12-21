# Real-time bilingual timeline

The timeline lets a user explicitly start and pause a session, see aligned source and translated sentences with real playback events, restore the record after refresh, and keep the workspace usable at desktop, tablet, and phone sizes.

## Sub-features

- `timeline-start` starts the prepared mock session from the transport control.
- `timeline-cues` renders bilingual cues and observes playback progress.
- `timeline-pause` pauses capture without discarding the model or timeline.
- `timeline-restore` restores the selected session and cues after refresh.
- `timeline-layout` keeps document-level overflow out of desktop, tablet, and mobile layouts.

## How to get to it (user POV)

- Open the local VoiceLive console and select the seeded session.
- Choose `开始` or `继续` in the bottom transport bar; choose `暂停` to pause.
- Refresh the browser to restore the persisted session.
- Resize the browser or use a phone-sized viewport.

## Driving it with Playwright browser_acceptance

Preconditions:

- The harness has created and prepared a session titled `秋季发布会 · 双语同传` with mock source, translator, and output.
- The browser is at 1440×900 and the console shows that session title.

- **Start.** Run `await page.locator("#playToggle").click()`. Wait for `.segment .source-line`; the first source contains `Mock source`, the first `.translation-line` contains `模拟译文`, and the authenticated session snapshot reports `metrics.playback_started > 0`.
- **Pause.** Run `await page.locator("#playToggle").click()` again. Poll `GET /api/sessions/{id}` until `state == "paused"`; the rendered timeline remains available.
- **Restore.** Run `await page.reload({ waitUntil: "domcontentloaded" })`. Wait for `#sessionTitle` to contain the current title and for `.segment` to reappear; `#sessionTotal` remains `01` and `localStorage.voicelive.session` is the same ID.
- **Capture desktop proof.** Run `await page.screenshot({ path: path.join(root, "runtime", "voicelive-desktop-acceptance.png"), fullPage: true })`. The saved image shows the restored bilingual session.
- **Check layouts.** Evaluate document and body widths at 1440×900, 1024×768, and 390×844. Document dimensions must not exceed the viewport, `#timelineScroll` has `overflow-y: auto`, and mobile body width equals document width.
- **Capture mobile proof.** Refresh at 390×844, wait for the same title and a segment, then save `runtime/voicelive-mobile-acceptance.png`. The browser run ends with no collected `pageerror` entries.

## Gotchas

- Mock playback is real event flow through the mock output boundary, but it does not prove audible native TTS.
- A healthy HTTP response alone is not UI readiness; wait for the seeded title.
- Do not use only a screenshot as proof of playback. Keep the API playback metric assertion with it.
- Refresh restores history and configuration, not an active capture state; do not expect a restarted session to claim it is still running.
