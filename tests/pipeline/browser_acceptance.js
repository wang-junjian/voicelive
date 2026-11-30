import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..");

async function main() {
const runtime = fs.mkdtempSync(path.join(os.tmpdir(), "voicelive-browser-acceptance-"));
const logPath = path.join(runtime, "core.log");
const log = fs.openSync(logPath, "a");
let core;
let browser;
let page;
let port;
let token;

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
const api = async (route, method = "GET", body) => {
  const response = await fetch(`http://127.0.0.1:${port}${route}`, {
    method,
    headers: { "content-type": "application/json", ...(token ? { authorization: `Bearer ${token}` } : {}) },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const text = await response.text();
  if (!response.ok) throw new Error(`${method} ${route}: ${response.status} ${text}`);
  return text ? JSON.parse(text) : null;
};
const waitFor = async (predicate, message, timeout = 12000) => {
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) {
    const value = await predicate();
    if (value) return value;
    await sleep(100);
  }
  throw new Error(message);
};
const layout = async () => page.evaluate(() => ({
  width: innerWidth,
  height: innerHeight,
  documentWidth: document.documentElement.scrollWidth,
  documentHeight: document.documentElement.scrollHeight,
  bodyWidth: document.body.scrollWidth,
  bodyHeight: document.body.scrollHeight,
  timelineOverflow: getComputedStyle(document.getElementById("timelineScroll")).overflowY,
}));

try {
const binary = path.join(root, "target", "debug", "simulmt-app");
const build = spawnSync("cargo", ["build", "--package", "simulmt-app", "--locked"], {
  cwd: root,
  stdio: "inherit",
});
if (build.status !== 0) throw new Error("cargo build --package simulmt-app --locked failed");
browser = await chromium.launch({ headless: true, channel: "chromium" });
page = await browser.newPage();
fs.mkdirSync(path.join(root, "runtime"), { recursive: true });

  port = await new Promise((resolve, reject) => {
    const server = net.createServer();
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const value = server.address().port;
      server.close(() => resolve(value));
    });
  });
  core = spawn(binary, [], {
    cwd: root,
    env: {
      ...process.env,
      SIMULMT_ROOT: root,
      SIMULMT_RUNTIME_DIR: runtime,
      SIMULMT_ADDR: `127.0.0.1:${port}`,
    },
    stdio: ["ignore", log, log],
  });
  await waitFor(async () => {
    if (core.exitCode !== null) throw new Error(fs.readFileSync(logPath, "utf8"));
    try { return (await api("/api/health")).status === "ok"; } catch { return false; }
  }, "Core did not become healthy");
  token = JSON.parse(fs.readFileSync(path.join(runtime, "bootstrap.json"), "utf8")).token;

  const config = await api("/api/default-config");
  config.source = { type: "mock", frames: 30 };
  config.translator = { type: "mock" };
  config.output = { type: "mock" };
  let session = await api("/api/sessions", "POST", config);
  const id = session.session_id;
  session = await api(`/api/sessions/${id}/title`, "PUT", { title: "秋季发布会 · 双语同传" });
  await api(`/api/sessions/${id}/prepare`, "POST", {});
  await waitFor(async () => (await api(`/api/sessions/${id}`)).state === "ready", "mock model not ready");

  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  await page.route("**/api/default-config", async route => {
    const response = await route.fetch();
    const json = await response.json();
    delete json.playback;
    json.latency_mode = "balanced";
    await route.fulfill({ response, json });
  });
  await page.setViewportSize({ width: 1440, height: 900 });
  await page.goto(`http://127.0.0.1:${port}/#auth=${token}`, { waitUntil: "domcontentloaded" });
  await page.waitForFunction(() => document.querySelector("#sessionTitle")?.value === "秋季发布会 · 双语同传");
  assert.equal(await page.locator(".brand-name").textContent(), "声译");
  assert.equal(await page.locator("#speedSummary").textContent(), "快速播报");
  assert.equal(await page.locator("#playbackControl [data-playback]").count(), 2);
  assert.equal(await page.locator('#playbackControl [data-playback="fast_pace"]').isChecked(), true);
  assert.equal(await page.locator('#playbackControl [data-playback="catchup"]').isChecked(), false);
  assert.equal(await page.locator("#sessionTotal").textContent(), "01");
  assert.equal(await page.locator("#newSession").textContent(), "新同传");
  assert.equal(await page.getByText("PRIVATE WORKSPACE", { exact: true }).count(), 0);
  assert.match(await page.locator("#headerDuration").textContent(), /^音频 \d{2}:\d{2}/);
  assert.equal(await page.locator(".debug-metrics").count(), 0);
  assert.equal(await page.locator("text=实时区域").count(), 0);
  assert.equal(await page.locator("text=清空").count(), 0);

  await page.locator("#playToggle").click();
  await page.waitForSelector(".segment .source-line");
  await waitFor(async () => (await api(`/api/sessions/${id}`)).metrics.playback_started > 0, "no real mock playback event");
  assert.match(await page.locator(".segment .source-line").first().textContent(), /Mock source/);
  assert.match(await page.locator(".segment .translation-line").first().textContent(), /模拟译文/);
  await page.locator("#playToggle").click();
  await waitFor(async () => (await api(`/api/sessions/${id}`)).state === "paused", "UI did not pause");

  await page.locator("#sessionTitle").fill("产品验收 · 声译");
  const renameResponseEvent = page.waitForResponse(response => response.url().includes(`/api/sessions/${id}/title`));
  await page.locator("#sessionTitle").press("Enter");
  const renameResponse = await renameResponseEvent;
  assert.equal(renameResponse.status(), 200, await renameResponse.text());
  await page.waitForFunction(() => document.querySelector(".session-item-title")?.textContent === "产品验收 · 声译");
  await page.locator("#speedButton").click();
  await page.locator('#playbackControl [data-playback="fast_pace"]').uncheck();
  await page.waitForFunction(() => JSON.parse(localStorage.getItem("voicelive.playback"))?.fast_pace === false);
  await page.locator('#playbackControl [data-playback="catchup"]').check();
  await page.waitForFunction(() => JSON.parse(localStorage.getItem("voicelive.playback"))?.catchup === true);
  assert.equal(await page.locator("#speedMenu").isVisible(), true);
  assert.equal(await page.locator("#speedButton").getAttribute("aria-expanded"), "true");
  await waitFor(async () => {
    const snapshot = await api(`/api/sessions/${id}`);
    return snapshot.config.playback.fast_pace === false && snapshot.config.playback.catchup === true;
  }, "playback switches did not reach Core");
  await page.locator("#openSettings").click();
  await page.waitForSelector("#panelContent .playback-settings");
  assert.equal(await page.locator('#panelContent [data-playback="fast_pace"]').isChecked(), false);
  assert.equal(await page.locator('#panelContent [data-playback="catchup"]').isChecked(), true);
  assert.equal(await page.locator("#panelTitle").textContent(), "设置");
  assert.equal(await page.locator("#panelContent").getByText("会话概览").count(), 0);
  await page.locator("#closePanel").click();

  await page.locator("#openInfo").click();
  await page.waitForSelector('[data-export="srt"]');
  assert.equal(await page.locator("#panelTitle").textContent(), "会话信息");
  assert.equal(await page.locator('[data-export]').count(), 3);
  const exportResponseEvent = page.waitForResponse(response => response.url().includes(`/api/sessions/${id}/export.srt`));
  const exportDownloadEvent = page.waitForEvent("download");
  await page.locator('[data-export="srt"]').click();
  const exportResponse = await exportResponseEvent;
  const exportDownload = await exportDownloadEvent;
  assert.equal(exportResponse.status(), 200);
  assert.match(fs.readFileSync(await exportDownload.path(), "utf8"), /-->/);
  assert.equal(await page.locator("#toastRegion .toast").count(), 0);
  const audioSeconds = Math.floor((await api(`/api/sessions/${id}`)).metrics.captured_duration_us / 1e6);
  const expectedAudioDuration = [Math.floor(audioSeconds / 60), audioSeconds % 60].map(value => String(value).padStart(2, "0")).join(":");
  assert.equal(await page.locator("#panelAudioDuration").textContent(), expectedAudioDuration);
  await page.locator("#closePanel").click();

  await page.reload({ waitUntil: "domcontentloaded" });
  await page.waitForFunction(() => document.querySelector("#sessionTitle")?.value === "产品验收 · 声译");
  await page.waitForSelector(".segment");
  assert.equal(await page.locator("#sessionTotal").textContent(), "01");
  assert.equal(await page.locator('#playbackControl [data-playback="fast_pace"]').isChecked(), false);
  assert.equal(await page.locator('#playbackControl [data-playback="catchup"]').isChecked(), true);
  assert.equal(await page.locator("#speedSummary").textContent(), "固定原速 · 追平");
  assert.equal(await page.evaluate(() => localStorage.getItem("voicelive.session")), id);
  await page.screenshot({ path: path.join(root, "runtime", "voicelive-desktop-acceptance.png"), fullPage: true });

  await page.goto(`http://127.0.0.1:${port}/?debug=1`, { waitUntil: "domcontentloaded" });
  await page.waitForSelector("#openSettings");
  await page.locator("#openSettings").click();
  await page.waitForSelector(".debug-metrics");
  await page.goto(`http://127.0.0.1:${port}/`, { waitUntil: "domcontentloaded" });
  await page.waitForSelector("#openSettings");
  await page.locator("#openSettings").click();
  await page.waitForSelector("#panelContent .playback-settings");
  assert.equal(await page.locator(".debug-metrics").count(), 0);
  await page.locator("#closePanel").click();

  const createResponseEvent = page.waitForResponse(response => response.url().endsWith("/api/sessions") && response.request().method() === "POST");
  await page.locator("#newSession").click();
  const createResponse = await createResponseEvent;
  assert.equal(createResponse.status(), 200, await createResponse.text());
  const createBody = createResponse.request().postDataJSON();
  assert.equal(createBody.latency_mode, undefined);
  assert.equal(createBody.playback.fast_pace, false);
  assert.equal(createBody.playback.catchup, true);
  await page.waitForFunction(() => document.querySelector("#sessionTotal")?.textContent === "02");
  const secondId = await page.evaluate(() => localStorage.getItem("voicelive.session"));
  assert.equal((await api(`/api/sessions/${secondId}`)).state, "idle");
  assert.equal((await api(`/api/sessions/${id}`)).state, "paused");

  await page.locator("#playToggle").click();
  await waitFor(async () => (await api(`/api/sessions/${secondId}`)).state === "running", "new session did not start explicitly");
  assert.equal((await api(`/api/sessions/${id}`)).state, "idle");
  await page.locator("#sourceButton").click();
  await page.waitForSelector('[data-source-choice="system"]');
  assert.equal(await page.locator('[data-source-choice="microphone"]').count(), 1);
  assert.equal(await page.locator('[data-source-choice="media"]').count(), 1);
  assert.equal(await page.getByText("选取正在播放").count(), 0);
  await page.evaluate(() => {
    window.__nativeMediaRequests = 0;
    window.webkit = { messageHandlers: { selectMedia: { postMessage: () => { window.__nativeMediaRequests += 1; } } } };
  });
  await page.locator('[data-source-choice="media"]').click();
  assert.equal(await page.evaluate(() => window.__nativeMediaRequests), 1);
  await page.evaluate(() => { delete window.webkit; });
  await page.locator("#sourceButton").click();
  await page.waitForSelector('[data-source-choice="media"]');
  const wav = Buffer.alloc(44 + 320000);
  wav.write("RIFF", 0);
  wav.writeUInt32LE(wav.length - 8, 4);
  wav.write("WAVEfmt ", 8);
  wav.writeUInt32LE(16, 16);
  wav.writeUInt16LE(1, 20);
  wav.writeUInt16LE(1, 22);
  wav.writeUInt32LE(16000, 24);
  wav.writeUInt32LE(32000, 28);
  wav.writeUInt16LE(2, 32);
  wav.writeUInt16LE(16, 34);
  wav.write("data", 36);
  wav.writeUInt32LE(320000, 40);
  const fileChooserEvent = page.waitForEvent("filechooser");
  await page.locator('[data-source-choice="media"]').click();
  const fileChooser = await fileChooserEvent;
  await fileChooser.setFiles({ name: "本地验收.wav", mimeType: "audio/wav", buffer: wav });
  await page.waitForFunction(() => document.querySelector("#sessionTitle")?.value === "本地验收.wav");
  await page.waitForFunction(() => document.querySelector("#sessionTotal")?.textContent === "03");
  const mediaId = await page.evaluate(() => localStorage.getItem("voicelive.session"));
  let snapshot = await api(`/api/sessions/${mediaId}`);
  assert.equal(snapshot.state, "idle");
  assert.equal(snapshot.config.source.type, "file");
  assert.equal((await api(`/api/sessions/${secondId}`)).state, "running");
  assert.equal(await page.locator("#sourceName").textContent(), "本地验收.wav");
  await page.locator("#playToggle").click();
  await waitFor(async () => (await api(`/api/sessions/${mediaId}`)).state === "running", "media session did not start explicitly");
  assert.equal((await api(`/api/sessions/${secondId}`)).state, "idle");
  await page.locator("#playToggle").click();
  await waitFor(async () => (await api(`/api/sessions/${mediaId}`)).state === "paused", "media session did not pause");
  assert.equal(await page.locator("#toastRegion .toast").count(), 0);

  for (const current of [mediaId, secondId]) {
    assert.equal(await page.evaluate(() => localStorage.getItem("voicelive.session")), current);
    await page.locator("#openInfo").click();
    await page.locator("#deleteCurrent").click();
    await page.waitForSelector("#deleteModal:not([hidden])");
    await page.locator("#confirmDelete").click();
    await page.waitForFunction(() => document.querySelector("#deleteModal")?.hidden);
    await waitFor(async () => (await page.evaluate(() => localStorage.getItem("voicelive.session"))) !== current, "active session did not change after deletion");
  }
  await page.waitForFunction(() => document.querySelector("#sessionTotal")?.textContent === "01");
  assert.equal(await page.locator("#sessionTitle").inputValue(), "产品验收 · 声译");

  const desktop = await layout();
  assert.ok(desktop.documentWidth <= desktop.width, JSON.stringify(desktop));
  assert.ok(desktop.documentHeight <= desktop.height, JSON.stringify(desktop));
  assert.equal(desktop.timelineOverflow, "auto");

  await page.setViewportSize({ width: 1024, height: 768 });
  const tablet = await layout();
  assert.ok(tablet.documentWidth <= tablet.width, JSON.stringify(tablet));
  assert.ok(tablet.documentHeight <= tablet.height, JSON.stringify(tablet));

  await page.setViewportSize({ width: 390, height: 844 });
  const mobile = await layout();
  assert.ok(mobile.documentWidth <= mobile.width, JSON.stringify(mobile));
  assert.ok(mobile.documentHeight <= mobile.height, JSON.stringify(mobile));
  assert.equal(mobile.bodyWidth, mobile.documentWidth);
  await page.reload({ waitUntil: "domcontentloaded" });
  await page.waitForFunction(() => document.querySelector("#sessionTitle")?.value === "产品验收 · 声译");
  await page.waitForSelector(".segment");
  await page.screenshot({ path: path.join(root, "runtime", "voicelive-mobile-acceptance.png"), fullPage: true });
  await page.evaluate(() => {
    localStorage.removeItem("voicelive.playback");
    localStorage.setItem("voicelive.policy", "complete");
  });
  await page.reload({ waitUntil: "domcontentloaded" });
  await page.waitForFunction(() => document.querySelector("#sessionTitle")?.value === "产品验收 · 声译");
  assert.equal(await page.locator('#playbackControl [data-playback="fast_pace"]').isChecked(), false);
  assert.equal(await page.locator('#playbackControl [data-playback="catchup"]').isChecked(), false);
  assert.equal(await page.locator("#speedSummary").textContent(), "固定原速");
  assert.deepEqual(errors, []);

  await api(`/api/sessions/${id}/stop-model`, "POST", {});
  return {
    ok: true,
    ui: true,
    mock_pipeline: true,
    playback_events: true,
    download: "srt",
    refresh_restore: true,
    legacy_preference_migration: true,
    debug_not_sticky: true,
    create_delete: true,
    model_handoff: true,
    media_file_chooser: true,
    media_explicit_start: true,
    success_toasts_suppressed: true,
    layouts: { desktop, tablet, mobile },
    javascript_errors: errors,
    real_audio_or_model: false,
  };
} finally {
  if (browser) await browser.close();
  if (core && core.exitCode === null) {
    core.kill("SIGTERM");
    await Promise.race([
      new Promise(resolve => core.once("exit", resolve)),
      sleep(5000).then(() => { if (core.exitCode === null) core.kill("SIGKILL"); }),
    ]);
  }
  fs.closeSync(log);
  fs.rmSync(runtime, { recursive: true, force: true });
}
}

main()
  .then(result => console.log(JSON.stringify(result, null, 2)))
  .catch(error => {
    console.error(error);
    process.exitCode = 1;
  });
