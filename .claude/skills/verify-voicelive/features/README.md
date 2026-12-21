# VoiceLive verification map

This directory is the maintained source for verifying the user-facing behavior of 声译 VoiceLive. Read this index before driving the app, then use the matching feature file as the recipe.

## Baseline preconditions

- Run from the VoiceLive repository root with Node `>=22`, the Rust toolchain, npm dependencies, and Playwright Chromium available.
- Use `npm run test:browser` through the Launch command in `../SKILL.md`; it builds the current Core and owns a random loopback port, Chromium process, and empty temporary runtime.
- Never attach to an existing Core at `127.0.0.1:8780` or reuse the user's normal runtime.
- The seeded session uses 30 mock source frames, mock translation, and mock playback through the existing session API. No real model or audio device is used.
- Keep the generated evidence directory and its log and screenshots after cleanup.

## Driving conventions

- Start every recipe from the isolated baseline created by `tests/pipeline/browser_acceptance.js`.
- Prefer the stable IDs and data attributes named in the feature files over DOM position or coordinates.
- Run browser actions through Playwright; use the authenticated session API only as a second read-only view or to establish the mock production boundary.
- Treat every command and selector as literal. Wait for the named response, DOM state, download, or API state rather than a fixed delay.
- The current harness runs the full journey and has no per-feature filter. Report coverage only for actions and assertions present in the resulting log.

## Proof and skip reporting

- Capture the user action and the resulting state, not only the final screen.
- Mutation proof includes a read-only API response, refreshed UI, downloaded file, or persisted browser value that confirms the side effect.
- Record each run in `runtime/verification/<timestamp>/browser-acceptance.log`; retain desktop and mobile screenshots beside it.
- A successful run reports `real_audio_or_model: false`. Real model quality, audio Tap, microphone permission, native TTS listening, and the WKWebView shell remain unverified and must be reported separately.
- Report an unreachable path with the attempted action and unmet precondition. Do not report a skipped entry point as verified through a different path.

## Feature entry contract

Each feature file starts with an H1 title and one paragraph describing the user-visible behavior. It then uses exactly four H2 sections in this order: `Sub-features`, `How to get to it (user POV)`, `Driving it with Playwright browser_acceptance`, and `Gotchas`.

## Features

- [Real-time bilingual timeline](./realtime-timeline.md) covers explicit start/pause, bilingual mock output, playback events, refresh restoration, and responsive layouts.
- [Session management](./session-management.md) covers rename, create, model handoff, switching, and confirmed deletion.
- [Playback policies and settings](./playback-policies.md) covers transport/settings synchronization, persistence, and non-sticky diagnostics.
- [Export and session information](./export-and-information.md) covers session details, SRT download, duration, and available export formats.
- [Local media import](./media-import.md) covers browser/native file selection, isolated media sessions, explicit start, and source handoff.
