---
name: verify-voicelive
description: 验证声译 VoiceLive 的本地 Web 控制台、会话、播放、导出与媒体导入行为；在 UI、Core API 或用户链路改动后，通过隔离 Core 和 Playwright 获取真实用户路径证据。
---

# Verify VoiceLive

使用仓库现有的 `tests/pipeline/browser_acceptance.js`。它构建当前 Rust Core，以随机 loopback 端口和空临时 runtime 启动隔离实例，再用 Playwright Chromium 驱动真实 Web 控制台。不要连接用户正在使用的 `127.0.0.1:8780`，不要加载真实模型或接管系统音频。

## Launch

先阅读 `features/README.md`，再按具体功能文件核对入口和证明标准。在仓库根目录执行以下完整验证入口；它不是只启动服务器，而是依次完成构建、启动、doctor、用户路径驱动、证据采集和清理：

```bash
EVIDENCE_DIR="runtime/verification/$(date +%Y%m%d-%H%M%S)"
mkdir -p "$EVIDENCE_DIR"
set -euo pipefail
npm run test:browser 2>&1 | tee "$EVIDENCE_DIR/browser-acceptance.log"
cp runtime/voicelive-desktop-acceptance.png runtime/voicelive-mobile-acceptance.png "$EVIDENCE_DIR/"
printf 'Evidence directory: %s\n' "$EVIDENCE_DIR"
```

`npm run test:browser` 会执行 `cargo build --package simulmt-app --locked`，因此不会意外验证陈旧二进制。Core 从空数据目录启动，由 `/api/health` 返回 `status: "ok"` 和带 Bearer token 的 `/api/default-config` 成功响应判定服务可用；浏览器随后等待 `#sessionTitle` 显示预置会话，才认为控制台可用。token 从该次临时 runtime 的 `bootstrap.json` 读取，不写入证据日志。

需要补齐依赖时，在仓库根目录运行 `npm install` 和 `npx playwright install --no-shell chromium`。Node 必须满足 `package.json` 的 `>=22` 要求。

如果 Rustup 因本机安装目录权限而无法同步 `rust-toolchain.toml`，先修复该安装，不要用 `sudo` 运行验收。仅当 `RUSTUP_TOOLCHAIN=stable rustc --version` 明确显示与项目固定版本完全一致的 `1.93.0` 时，才可以临时用 `RUSTUP_TOOLCHAIN=stable npm run test:browser` 运行同一编译器；其他 stable 版本不能替代固定工具链。

Core 本身可与用户实例并行，但不要并行运行两个该浏览器验收命令：两者会把最终截图写到相同的 `runtime/voicelive-*-acceptance.png`，证据会竞争。

## Doctor

把 harness 在驱动前自动执行的以下组合检查作为只读 doctor；任一条件失败就停止，不要继续点击界面：

- 当前源码已成功构建出 `target/debug/simulmt-app`，启动的是本 harness 创建的子进程和随机端口，而不是既有 Core。
- 未认证 `GET /api/health` 返回 `status: "ok"`；使用该次隔离 runtime 的 token 发起的只读 `GET /api/default-config` 成功，证明进程、认证和 API 都可用。
- 页面加载后 `#sessionTitle` 变为 `秋季发布会 · 双语同传`，证明 WebSocket/REST 初始化已完成，而不只是端口可连接。

失败时先查看 `$EVIDENCE_DIR/browser-acceptance.log`。不要通过连接默认 8780 端口来“重试”，也不要把其他实例的结果记为本次验证。

## Drive

完整驱动命令就是 Launch 中的 `npm run test:browser`；当前 harness 没有单功能过滤参数，一次成功运行会覆盖功能映射中的全部入口。按 `features/` 中对应文件核对动作和结果，不要把某一项未执行的入口写成已验证。

使用仓库已有的稳定句柄：`#newSession`、`#sessionTitle`、`#playToggle`、`#strategyControl [data-policy]`、`#openSettings`、`#openInfo`、`[data-export]`、`#sourceButton`、`[data-source-choice]`、`#deleteCurrent` 和 `#confirmDelete`。等待具体 DOM、下载、响应或 API 状态，不要用固定 sleep 代替就绪条件。

模拟链路只通过现有生产边界 `/api/default-config` 与 `/api/sessions` 配置 mock source、translator 和 output；实际用户动作仍由 Playwright 在控制台完成。不要调用内部 setter 或添加 test-only 端点来证明用户行为。

## Evidence

每次成功运行必须保留：

- `$EVIDENCE_DIR/browser-acceptance.log`：完整命令输出和最终 JSON，记录动作断言、布局结果、JavaScript 错误及覆盖范围。
- `$EVIDENCE_DIR/voicelive-desktop-acceptance.png`：1440×900 下刷新恢复后的时间线。
- `$EVIDENCE_DIR/voicelive-mobile-acceptance.png`：390×844 下刷新恢复后的时间线。

证明必须同时包含用户动作和结果状态，并用只读第二视图核对副作用。例如：点击开始后出现 `.segment`，同时 API 的 `metrics.playback_started > 0`；重命名后列表标题更新且 title 请求返回 200；SRT 下载响应为 200 且文件包含 `-->`；新媒体会话创建后，通过会话 API 确认 `source.type == "file"`。

成功日志中的 `real_audio_or_model` 必须为 `false`：这套证明不覆盖真实 Hy-SimulMT 模型、系统/应用音频 Tap、麦克风权限、原生 TTS 听感或 WKWebView 壳。不要把这些未覆盖项报告为已验证。截图只证明可见状态，必须结合日志中的动作和 API 断言。

## Cleanup

harness 的 `finally` 会关闭它启动的 Chromium，向它持有的 Core PID 发送 `SIGTERM`，必要时在 5 秒后发送 `SIGKILL`，并删除本次 `voicelive-browser-acceptance-*` 临时 runtime。断言失败也走同一清理路径；让进程自然结束，不要在外部强制终止 wrapper。

证据位于独立的 `runtime/verification/<时间戳>/`，清理不会删除。不要使用 `pkill`、`killall` 或按进程名清理，也不要删除用户现有的 `runtime/voicelive.db`、媒体或缓存。运行结束后确认 `$EVIDENCE_DIR` 中日志和两张截图仍存在。

## Helpers

本技能不新增 helper。唯一驱动器是仓库已有的 `tests/pipeline/browser_acceptance.js`，调用方式为：

```bash
npm run test:browser
```

低层 HTTP 行为需要补充证明时，可另外运行 `python3 tests/pipeline/acceptance_voicelive.py`；它同样使用独立端口、临时 runtime 和 mock 链路，但不能替代上述浏览器用户路径证据。
