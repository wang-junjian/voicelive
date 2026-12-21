# VoiceLive 智能体信任契约

本契约把信任绑定到**具体工作流、具体改动和可复查证据**，不给某个模型或智能体一个全局信任分。灵感来自 Poteto 的“观察 → 固化 → 一次做对 → 例行运行”与 [Loops You Can Trust](https://x.com/poteto/article/2069824386283319343)；本地操作以本文件、策略 JSON 和运行器为准。

## 信任阶梯

| 等级 | 必需事实 | 允许的授权 |
| --- | --- | --- |
| `observed` | 操作者看过一次真实执行，并记录纠正与边界 | 同类任务仍需逐步观察 |
| `codified` | 流程已有提交的技能或脚本，输入、停止条件和证据位置明确 | 智能体可执行流程，交付仍需当前证据 |
| `one-shot` | 同一流程在新上下文中一次完成，当前 manifest 通过，所需独立复核完成 | 可放手执行单次同类任务；范围扩大即降级 |
| `routine` | `one-shot` 的全部条件，加上用户明确批准的触发器、频率、权限和停止条件 | 仅可在登记范围内自动触发 |

`.agents/trust-registry.json` 是等级账本。智能体不能因一次成功自行升到 `routine`，也不能把 `codified` 解读为“已经通过”。当前三个已登记流程均为 `codified`，没有任何例行自动化授权。

## 当前证据

完成声明必须对应当前工作区，而不是 HEAD 上曾经通过的测试。

```bash
# 查看将执行哪些证明，以及哪些行为仍无自动证据
node scripts/agent-trust.mjs plan --path crates/core/src/run.rs

# 根据全部已跟踪改动和未忽略新文件选择证明，执行并保存 manifest
node scripts/agent-trust.mjs run --auto

# 明确运行一套完整证明
node scripts/agent-trust.mjs run --profile full

# 检查 manifest 内部完整性，并要求它仍对应当前工作区
node scripts/agent-trust.mjs verify runtime/verification/<run>/manifest.json
```

运行器把 stdout、stderr、声明的截图和 `manifest.json` 保存到 `runtime/verification/<run>/`。manifest 记录命令、退出码、时长、文件哈希、HEAD 和工作区补丁指纹；当 index 按路径同时偏离 HEAD 与 worktree 时，指纹额外绑定该路径两端的实际补丁，避免未验证内容经暂存区进入提交。运行期间补丁发生变化会使整次结果失效；之后继续改动也会使 `verify` 报告 `stale`。

哈希用于发现陈旧或混杂的证据，不是抵御恶意篡改的签名。CI 在干净 checkout 中独立重跑同一策略，并从 PR base 或 push 前提交检查补丁。`full` 的必需 gate 集合固定在运行器中，策略降级会拒绝启动。仓库内校验用于防止误降级，不能抵御同时修改运行器和 CI 的作者；保护分支必须对这些文件要求 maintainer review，才构成仓库外的授权边界。

分享证据前检查日志和截图；不得提交 token、个人信息或用户媒体。CI artifact 不提供通用脱敏，新增 gate 时必须检查其输出和声明的 artifact。

## 证明边界

- 自动分派来自 `.agents/trust-policy.json`。未知路径走 `full` 并要求人工确认，不能默认降级为文档改动。
- `run --auto` 失败或无法启动时分别报告 `failed` 或 `inconclusive`。减少检查、改写断言或换用旧证据不能消除失败。
- `mock` 证明不覆盖真实 Hy-SimulMT、系统/应用音频 Tap、麦克风权限、原生 TTS 听感或 WKWebView。计划会把这些缺口列入 `manual_requirements`，最终报告必须保留。
- CaptureRun 的通过只覆盖技能声明的深度与顺序动作。修改其真实代码或检查器时，必须执行负向控制并恢复变体。
- 高风险路径要求未编写改动的 fresh reviewer。作者的自审、同一上下文中的复述和绿色 CI 都不代替这次复核。

## 叫停与升级

任一步骤都可以停止流程：无法复现、证据不全、工作区在验证期间变化、范围超出登记、需要删除数据或执行对外动作。停止时保留证据并报告具体缺口。

重复纠正应优先变成类型、结构、lint 或自动 gate；其次才是技能和文档。例行任务必须登记触发频率、权限、停止条件和用户批准。花钱、公开发布、对外消息、部署、数据删除与自动合并始终需要单独授权，不能从测试信任继承。
