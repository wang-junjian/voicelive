# Local media import

Local media import lets a user choose an audio/video file from the browser or native macOS bridge, creates an independent idle session for that source, and starts it only through an explicit user action while other capture is handed off safely.

## Sub-features

- `media-source-menu` exposes system, microphone, and local media choices.
- `media-native-bridge` sends one native selection request when the WKWebView bridge is present.
- `media-file-chooser` imports a WAV through the browser file chooser.
- `media-session` creates an idle file-backed session with the imported filename.
- `media-start` explicitly starts the media session and idles the previous capture.

## How to get to it (user POV)

- Choose the current source name in the bottom-left transport control.
- Choose `本地音视频` from the source menu.
- Select a supported local file in the browser or native file picker.
- Choose `开始` for the newly created media session, then `暂停`.

## Driving it with Playwright browser_acceptance

Preconditions:

- A second mock session is running, so media creation can be checked for non-interference.
- The test WAV is valid 16 kHz mono PCM16 and is supplied in memory as `本地验收.wav`.

- **Open source choices.** Run `await page.locator("#sourceButton").click()` and wait for `[data-source-choice="system"]`. There is exactly one microphone choice and one media choice.
- **Exercise native bridge.** Install the test `window.webkit.messageHandlers.selectMedia.postMessage` counter, click `[data-source-choice="media"]`, and require exactly one request. Delete the test bridge afterward; this checks only the bridge call, not a real native picker.
- **Use browser chooser.** Reopen `#sourceButton`, register `page.waitForEvent("filechooser")`, click `[data-source-choice="media"]`, then run `fileChooser.setFiles(...)` with the WAV buffer.
- **Confirm new session.** Wait for `#sessionTitle == "本地验收.wav"` and `#sessionTotal == "03"`. Read the new ID from localStorage and require API state `idle`, `config.source.type == "file"`, `#sourceName == "本地验收.wav"`, while the prior mock session remains `running`.
- **Start explicitly.** Run `await page.locator("#playToggle").click()`. Poll until the media session is `running`; the previous mock session becomes `idle`.
- **Pause.** Click `#playToggle` again and wait until the media session is `paused`. No error toast appears.
- **Clean up through UI.** Delete the media and second mock sessions through `#openInfo`, `#deleteCurrent`, and `#confirmDelete`, leaving the original renamed session.

## Gotchas

- Selecting a file creates a session but must not start capture automatically.
- The native bridge counter is a boundary mock, not proof of macOS file-picker rendering or user permission.
- Browser import proves the real upload and decode path for the supplied WAV; it does not prove every advertised media codec.
- The media session must be deleted through the UI during the test; temporary runtime cleanup alone would not prove deletion behavior.
