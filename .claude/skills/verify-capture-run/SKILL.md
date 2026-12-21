---
name: verify-capture-run
description: 形式化检查 VoiceLive CaptureRun 的翻译接纳与 epoch/生命周期隔离；在修改 crates/core/src/run.rs、CaptureRun 调用顺序、RunContext 或翻译提交逻辑后运行，穷举真实 Rust 代码的有界动作序列。
---

# Verify CaptureRun admission isolation

**属性：** 被 `accept_translation` 接纳的翻译必须属于当前 `RunContext`，并且在不插入另一个生命周期动作时立即获得 `commit` 能力；当前且可提交的翻译不能被误拒绝。

**危害：** 如果该属性失效，Candidate、已关闭或旧 epoch 的翻译可能进入新时间线并触发字幕/播放提交，造成跨运行污染。

本技能使用一个直接编译真实 `run.rs` 的穷举检查器，而不是手写 TLA+ 近似模型。这样真实代码的回归和负向变体都会由同一条命令直接暴露；Tokio/UUID 边界由真实 crate 提供，translator/output trait 由最小 stub 隔离。

## Coverage and sync record

- 同步提交：`ebceed4ffdb1ca19bc08dfe88368da3601fd5674`。
- 真实覆盖文件：`crates/core/src/run.rs`，通过 `include!` 编译，不是复制出来的实现。
- 覆盖函数：`CaptureRun::begin`、`activate`、`begin_drain`、`close`、`invalidate`、`current_context`、`accept_translation` 和 `commit`。
- 驱动动作：`Begin`、`Activate`、`Drain`、`Close`、`Invalidate`、`SubmitCurrent`、`SubmitStaleEpoch`。
- 验证边界：`verifier/src/main.rs` 中的 `CoreError`、`RunningTranslator` 和 `PlaybackControl` 只提供编译所需的最小生产边界；这些 stub 不验证真实错误类型、translator、output、数据库或网络行为。
- 依赖版本由 `verifier/Cargo.lock` 固定，编译器使用仓库要求的 Rust `1.93.0`。

如果 `run.rs`、`RunContext`、上述 trait 签名或调用合同在同步提交之后发生变化，先确认检查器仍准确描述新代码。只有完成这一复核并重新运行正/负向检查后，才能更新上面的同步提交；不要只机械替换哈希。

## Run

在仓库根目录执行：

```bash
cargo run --release --locked --manifest-path .claude/skills/verify-capture-run/verifier/Cargo.toml
```

成功输出包含 `"ok": true`、深度、动作数、已检查序列数、提交数和接纳数。默认深度为 6，7 种动作，共穷举 `7^6 = 117,649` 条完整序列；每条序列都从新的 `CaptureRun` 开始，避免顺序依赖。

如果 Rustup 因本机安装权限无法同步固定工具链，先修复安装，不要用 `sudo` 运行验证。仅当 `RUSTUP_TOOLCHAIN=stable rustc --version` 明确为 `1.93.0` 时，才可临时执行：

```bash
RUSTUP_TOOLCHAIN=stable cargo run --release --locked --manifest-path .claude/skills/verify-capture-run/verifier/Cargo.toml
```

其他 stable 版本不能替代项目固定编译器。

## Read a result

通过表示：在上述有界顺序动作范围内，真实 `run.rs` 满足接纳/提交合同。它不表示全系统或无界执行已被证明。

失败表示：输出给出动作序列、失败步数以及 candidate epoch、current epoch/source generation 和当时的 commit 能力。按代码术语把序列重放到 `run.rs`：

- `Begin` 对应 `begin`，创建 Candidate 并递增 epoch。
- `Activate` 对应 `activate`，使当前 Candidate 进入 Active。
- `Drain` 对应 `begin_drain`。
- `Close` / `Invalidate` 分别对应 `close` / `invalidate`。
- `SubmitCurrent` / `SubmitStaleEpoch` 构造相应 `TranslationEvent` 并调用 `accept_translation`。

先检查真实代码是否违反属性；只有证明反例与代码语义不一致时，才修正检查器。不要删除动作、降低深度或放宽断言来消除真实反例。修复产品代码必须另有用户授权。

## Required negative control

首次修改本技能、检查器或被覆盖代码后，用真实代码的临时变体验证检查器能够失败：

1. 在 `crates/core/src/run.rs` 的 `accept_translation` 中暂时移除 `RunPhase::Active | RunPhase::Draining` 阶段检查。
2. 运行上面的命令。检查器必须报告 Candidate 中的翻译被接纳但没有 commit 能力的反例；典型路径包含 `Begin` 后直接 `SubmitCurrent`。
3. 恢复该阶段检查，确认 diff 中没有遗留变体，再运行命令并恢复 `"ok": true`。

如果移除该检查后仍然通过，先修复检查器；不要修改负向变体来迎合一个失效的检查器，也不要交付未恢复的工作区。

## Scope and exclusions

该检查直接运行真实状态判定代码，但只覆盖每个 API 调用原子完成后的顺序组合。它不覆盖：

- 并发持有的 `RunCommit` guard、`commit_gate` 锁竞争或任务取消；
- `accept_audio`、source generation 轮换、`reset_backlog` 和方向切换；
- translator/output 的具体实现、SQLite 提交、WebSocket 广播和 SessionManager 的全局模型唯一性；
- 深度 6 以上的序列、时间/超时和真实进程行为。

这些未覆盖项需要各自的测试或验证目标，不能从本次通过推断。
