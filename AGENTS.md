# VoiceLive 智能体入口

- 项目架构、命令和安全边界以 [CLAUDE.md](CLAUDE.md) 为准；修改领域逻辑前按 [docs/agents/domain.md](docs/agents/domain.md) 阅读术语与 ADR。
- 规划、交付或宣布完成改动时，遵循 [.claude/skills/agent-trust/SKILL.md](.claude/skills/agent-trust/SKILL.md)。
- 信任等级、证据失效、独立复核与例行授权的唯一说明是 [docs/agents/trust.md](docs/agents/trust.md)。
- UI 与 CaptureRun 的覆盖边界分别由 `.claude/skills/verify-voicelive/` 和 `.claude/skills/verify-capture-run/` 定义。
