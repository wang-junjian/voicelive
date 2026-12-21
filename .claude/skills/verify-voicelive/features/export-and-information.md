# Export and session information

Session information lets a user inspect the current session's source, duration, state, and cue count, then download the persisted conversation as SRT, VTT, or translated audio when the required data is available.

## Sub-features

- `info-open` opens session details from the current conversation.
- `info-duration` matches displayed audio duration to the session metrics.
- `export-formats` exposes SRT, VTT, and WAV actions.
- `export-srt` downloads a non-empty subtitle file with timeline markers.

## How to get to it (user POV)

- Open `会话信息` from the current session header.
- Inspect `会话概览` and `下载会话`.
- Choose `SRT 字幕`; VTT and 译文音频 are adjacent export actions.

## Driving it with Playwright browser_acceptance

Preconditions:

- The renamed session `产品验收 · 声译` has persisted bilingual cues and a nonzero captured duration.
- No success toast is required for a valid download.

- **Open information.** Run `await page.locator("#openInfo").click()` and wait for `[data-export="srt"]`. `#panelTitle` reads `会话信息` and exactly three `[data-export]` actions are visible.
- **Download SRT.** Register `page.waitForResponse(...)` for `/api/sessions/{id}/export.srt` and `page.waitForEvent("download")`, then run `await page.locator('[data-export="srt"]').click()`. Require response status 200 and read the downloaded file; its text contains `-->`.
- **Check side effects.** `#toastRegion .toast` count remains zero, confirming that a successful download does not depend on a transient success message.
- **Verify duration.** Read `metrics.captured_duration_us` through the authenticated session API, truncate to whole seconds, and format as `MM:SS`. It equals `#panelAudioDuration`.
- **Close.** Run `await page.locator("#closePanel").click()` before continuing the remaining user journeys.

## Gotchas

- This browser journey downloads and validates SRT only. The presence of VTT and WAV buttons is not proof that those downloads succeeded.
- Mock output does not generate exportable translated audio. Do not claim WAV content verification from this run.
- For separate API-level SRT/VTT/WAV evidence, run `python3 tests/pipeline/acceptance_voicelive.py`; report it as a different harness and keep its result distinct.
- A browser download event alone is insufficient; also require the HTTP status and inspect the downloaded content.
