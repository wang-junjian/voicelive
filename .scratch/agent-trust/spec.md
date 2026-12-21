# Agent trust infrastructure

Status: implemented

## Goal

让 VoiceLive 的智能体工作从“作者声称完成”变成“审查者可定位当前补丁、重跑证明、检查覆盖边界并独立给出 verdict”。

## Sources and adaptation

- Kyle_13 的《Grok Bot 方法论》：https://x.com/kylewmi/status/2117471459803328912 。这是二手整理，本文只提炼信任阶梯、逐步授权、证据交付、可叫停闭环和纠正结构化。
- Poteto 的 pstack：采用真实产品验证、可验证单元、独立验证者和证据先于解释。
- OpenClaw 与 Hermes-Agent：采用短指令入口、脚本化门槛、行为证明和显式权限边界；不复制其大型多模块治理体系。

## Decisions

1. 信任属于工作流和范围，不属于模型。等级为 `observed → codified → one-shot → routine`。
2. 复用现有 Rust/mock/browser/security/CaptureRun 证明，不创建另一套测试实现。
3. `.agents/trust-policy.json` 同时驱动本地计划与 CI；未知路径 fail closed 到 `full`。
4. manifest 绑定 HEAD、已跟踪补丁、index 分歧和未忽略新文件，保存命令、日志、退出码与声明的截图。运行后补丁变化使证据失效，同内容暂存不改变证据。
5. 本地 manifest 是完整性记录，不是防伪签名；干净 checkout 的 CI 独立重跑固定 `full` 集合，保护分支与 maintainer review 才构成仓库外授权边界。
6. 真实模型、原生音频、不可逆动作、对外发布和自动合并不从 mock 证据继承授权。
7. Rust gate 最多并行 4 个测试用例，避免进程密集型 fixture 在本机默认 12 线程下超过短超时；测试内部并发保持不变。

## First increment

- [x] 策略、信任账本和路径分派。
- [x] 证据运行器及失效检查。
- [x] 单元和集成测试，包括失败与陈旧证据。
- [x] CI 使用同一运行器并保存 artifact。
- [x] 项目 skill、智能体入口和 PR 证据模板。
- [x] 已将本地 `full` profile 设为交付门槛；实际通过与否以最终 manifest 为准，报告保留真实模型、原生音频与其他未执行项。
