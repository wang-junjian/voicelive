---
status: accepted
---

# run module 拥有源代际切换

源代际切换同时影响 CaptureRun、translator、字幕与播放提交；只在 Session 调整调用顺序会留下旧代际回灌、源时间线重复累加和配置分裂。决定由 run module 唯一拥有源代际语义，以私有 TransitionSpec 集中切换顺序，资源仍按次借用，并用提交 capability 保证旧代际在 DB、内存投影与 WS 发布期间不会被换代穿透。

## Considered Options

- **调用者优先的统一 RunModule**：意图入口简单，但宽泛 RunEffects 会成为影子 Session，因此不采用其依赖形态。
- **最小 transition/admit/commit interface**：按次借用资源与持续提交 guard 被保留，但不让调用者面对通用 action 矩阵。
- **私有 TransitionSpec 的声明式切换**：私有行为数据被保留，但不把 translator、output、source 和全部资源事务下沉到 run module。

最终采用三者的混合：意图式 start、adopt、reset_backlog、set_direction；私有 TransitionSpec；按次借用资源；持续提交 capability。

## Consequences

- 方向意图先持久化，再执行不可逆切换；封口后失败关闭当前 run 并使会话 Faulted，不伪装恢复旧模型上下文。
- 新源代际的局部位置从零开始，全局 offset 接续当前源时间线 live edge；Hy 方向切换与显式 reset 必须共用局部上下文清理。
- 提交 capability 不覆盖 runtime 锁、模型 drain、TTS 或长播放等待；Core output 通过 speech token 传播 SpeechOrigin，flush 必须确认先前 Speak 已离开 Core 队列。
- 非 Running 改向延迟到下一次 start；模型进程恢复、rotation、输出恢复和 discontinuity 保持连续语义，不产生新源代际。
- 公共 REST/WebSocket 与 Swift 协议不变；run 资源提交与恢复仍是独立的后续深化问题。
