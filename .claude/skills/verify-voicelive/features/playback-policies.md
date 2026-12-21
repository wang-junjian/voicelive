# Playback policies and settings

Playback policies let a user independently enable 快速播报 and 自动追平 from the transport speed menu or settings, keep both entry points synchronized, persist preferences across refresh, migrate the old three-way preference, and inspect diagnostics without leaving debug mode enabled accidentally.

## Sub-features

- `policy-transport` changes the two switches independently from the bottom speed menu.
- `policy-settings` shows the same switch states in system settings.
- `policy-persist` restores the preferences after refresh.
- `policy-legacy` maps the old 保真 preference to both switches off.
- `debug-toggle` shows diagnostics only for an explicit debug entry point.

## How to get to it (user POV)

- Open the speed menu in the bottom transport bar. Turn off 快速播报 and turn on 自动追平.
- Open `设置` in the top bar and inspect the same two switches.
- Refresh the page and inspect the switch states and speed summary.
- Add `?debug=1` to the local console URL to inspect diagnostics. Return to the normal URL to hide them.

## Driving it with Playwright browser_acceptance

Preconditions:

- A session is open and the speed button shows 快速播报.
- Diagnostics are initially absent from the settings panel.

- **Change the transport switches.** Run `await page.locator("#speedButton").click()`. Uncheck `#playbackControl [data-playback="fast_pace"]` and check `#playbackControl [data-playback="catchup"]`. Wait until the corresponding booleans in `localStorage.getItem("voicelive.playback")` are false and true. The API must report the same values in `config.playback`.
- **Confirm settings synchronization.** Run `await page.locator("#openSettings").click()` and wait for `#panelContent .playback-settings`. The fast-pace input is unchecked and the catchup input is checked. `#panelTitle` reads `设置` and the settings panel does not show `会话概览`.
- **Close and reopen normally.** Run `await page.locator("#closePanel").click()`. Later refresh and check both inputs. `#speedSummary` reads `固定原速 · 追平`.
- **Check legacy migration.** Remove `voicelive.playback`, set `voicelive.policy` to `complete`, and reload. Both inputs are unchecked and the summary reads `固定原速`.
- **Inspect diagnostics.** Navigate to the same isolated origin with `/?debug=1`, open `#openSettings`, and wait for `.debug-metrics`.
- **Confirm non-stickiness.** Navigate to `/` without the debug query, open settings, and wait for `#panelContent .playback-settings`. `.debug-metrics` count is zero. Close with `#closePanel`.

## Gotchas

- Both transport and settings use `data-playback`. Scope selectors to `#playbackControl` or `#panelContent` to avoid changing the wrong entry point.
- The transport inputs are disabled while an update request is running. Wait for the next input to become enabled instead of sending two changes without waiting for Core.
- `localStorage` is supporting evidence for preference persistence, not a replacement for checking the rendered inputs, speed summary, and API configuration.
- Debug is URL/session driven and must not remain visible after returning to the normal console URL.
- Changing policy here does not prove differences in real TTS listening quality. The browser run uses mock output. Native player behavior is covered separately by `tests/pipeline/player_policies.py`.
