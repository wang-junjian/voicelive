---
name: agent-trust
description: 在 VoiceLive 中规划、交付或宣布完成改动，以及升级单次任务为例行自动化时使用；按当前补丁选择证明，保存可失效的证据，并显式处理独立复核与未覆盖行为。
---

# Agent Trust

目标不是生成一份“测试通过”的声明，而是让审查者能验证：**哪份改动，经过哪些证明，还有什么没有证明。**

## 1. 固定任务与信任范围

写下可判定的完成条件和会触达的产品路径。读取 `docs/agents/trust.md`；长任务或例行任务再读取 `.agents/trust-registry.json`。

完成条件必须包含真实可观察结果。信任等级属于工作流，不属于模型。没有 `routine` 登记和用户明确批准时，只执行本次授权的任务。

## 2. 先确定证明

对预期路径运行：

```bash
node scripts/agent-trust.mjs plan --path <path> [--path <path> ...]
```

改动已经形成后，用 `run --auto --dry-run` 从真实补丁重新计算。确认 `gates` 覆盖完成条件，并阅读全部 `manual_requirements`。自动计划不完整时，先修正 `.agents/trust-policy.json`，不要用更弱的 profile 绕过它。

## 3. 按可验证单元实施

每个单元只推进一个可检查变化。UI 行为同时阅读 `verify-voicelive` 及对应 feature map；CaptureRun 改动同时阅读 `verify-capture-run`。这两个技能拥有各自的证明语义，运行器只负责执行和封存，不能替代它们的边界说明。

保留失败证据。测试失败时先区分产品回归、测试过时和验证环境故障，再决定修改对象。

## 4. 封存当前证据

在仓库根目录运行：

```bash
node scripts/agent-trust.mjs run --auto
```

需要与 CI 完全一致的证明时运行 `--profile full`。成功后保存输出中的 manifest 路径，并执行：

```bash
node scripts/agent-trust.mjs verify <manifest-path>
```

`failed`、`inconclusive`、`stale` 或工作区验证期间变化都不是完成。后续任何实质改动都需要新证据；纯文档变化也由计划重新判定，不能自行假定旧证明仍有效。

## 5. 完成独立复核与缺口报告

计划包含 `independent-review` 时，把真实 diff、manifest 和任务完成条件交给一个未参与编写的 fresh reviewer。复核至少回答：

1. 哪些用户可观察行为已被证明？
2. 哪个检查即使任务仍坏也可能通过？
3. 哪些声明超出了覆盖边界？
4. 是否存在必须阻止交付的具体缺陷？

保存 reviewer 的 verdict 和发现路径。作者不能替 reviewer 给出 verdict。

最终报告依次给出：结果、manifest 路径、实际执行的检查、独立复核结果、未验证项。只声明证据真正覆盖的行为；没有运行的检查明确写成未运行。

## 6. 例行授权

只有流程达到 `one-shot` 后，才能向用户提出 `routine` 升级。升级请求必须列出触发器、最低频率、允许动作、停止条件和失败通知方式。获得明确批准后更新 registry；对外动作、不可逆操作和自动合并仍逐次授权。
