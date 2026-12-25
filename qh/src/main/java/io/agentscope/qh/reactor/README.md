# Reactor 教学 demo：客服机器人「小蜜」

这里用同一个场景，分十课讲完 Reactor 的所有核心特性，每课一个可运行的 `main`，关键行为配 `StepVerifier` 单测。
所有课程最后都落到同一个目的：**能看懂 AgentScope 里 ReAct 循环那几百行 `Flux` / `Mono` 代码**。

## 一、场景设定

用户在小蜜商城找客服，问「我的订单到哪了？」。一轮对话就是一条事件流：

```
TURN_START ──> THINKING ──> TOOL_CALL(查订单) ──> TOOL_RESULT ──> TEXT(流式回答，一块一块) ──> TURN_END
```

| 元素 | 场景里的意思 | 对应 AgentScope |
| --- | --- | --- |
| `BotEvent` | 一条客服事件（带线程名和时间戳） | `io.agentscope.core.event.AgentEvent` |
| `FakeModel.reply(...)` | 调一次大模型，逐字返回回答 | `ReActAgent` 里的模型调用 / `Model#stream` |
| `OrderService` / `LogisticsService` | 查订单（300ms）、查物流（500ms） | Tool（`Toolkit` 里的工具） |
| 两个前端同时看 | 网页端、手机端订阅同一会话 | 多个消费者订阅同一个事件流 |
| 用户关掉页面 | `dispose()` 取消订阅 | 取消（cancel）与清理 |
| 「看板」/「直播间」 | 热流，晚来的人错过就没了 | `AgentEventEmitter`、`Sinks` |

**为什么这个场景合适**：AI Agent 天生就是「长任务 + 流式输出 + 中途调工具 + 可取消」，不用硬凑，Reactor 的每个特性在这里都有真实位置：冷热、背压、并发、超时、重试、取消、上下文，全都不是编出来的。

## 二、目录与运行

```
qh/src/main/java/io/agentscope/qh/reactor/
├── L01_ColdAndHot.java           冷流 / 热流 / 订阅
├── L02_Creation.java             just / interval / generate / create / defer / Sinks
├── L03_MonoAndComposition.java   Mono、zip、flatMap、switchIfEmpty、Mono<Void>
├── L04_Concurrency.java          concatMap / flatMap / merge / switchMap
├── L05_ErrorsAndTimeout.java     onErrorReturn / onErrorResume / onErrorMap / timeout / retry
├── L06_ThreadsAndSchedulers.java publishOn / subscribeOn / boundedElastic / 阻塞调用
├── L07_Backpressure.java         limitRate / DROP / BUFFER / LATEST / ERROR
├── L08_Cancellation.java         dispose / takeUntilOther / using / doFinally
├── L09_ContextAndCache.java      contextWrite / deferContextual / cache / share / transform
├── L10_AgentWalkthrough.java     串起来：一个迷你 Agent，逐条对照 AgentScope
└── support/                      共享的领域模型（事件、假模型、两个假服务、老 DAO、打印工具）
```

每个 `L*` 类都有同名的 `L*Test`，用 `StepVerifier` 断言"行为"，不是断言"打印了什么"。

运行方式二选一：

- **IDE**：直接右键 `L01_ColdAndHot#main` → Run。每课独立，互不依赖。
- **命令行**（在仓库根目录）：

```bash
mvn -T1C -pl qh -am test -Dtest='L0*Test'      # 跑单测
java -cp "qh/target/classes;<依赖>" io.agentscope.qh.reactor.L01_ColdAndHot
```

> 绝大多数单测用 `StepVerifier.withVirtualTime` 把 150ms/300ms 的等待"虚拟快进"；只有
> 背压、取消这两课必须等真实定时器，各占几百毫秒。整套 38 个用例十几秒内跑完。
> 如果控制台中文乱码，是终端编码问题（GBK 终端看到 UTF-8 输出），在 IDE 里跑不会出现。

## 三、课程清单

| 课 | 主题 | 一句话要点 | 状态 |
| --- | --- | --- | --- |
| L01 | 冷流与热流 | 不订阅就不干活；冷流每个订阅者跑一遍，热流共享一条时间线 | 已完成 |
| L02 | 造数据 | `just`/`interval`/`generate`/`create`/`defer`/`Sinks` 各自的适用场景 | 已完成 |
| L03 | Mono 与拼接 | `Mono` 是 0 或 1 个值；`zip` 并行、`flatMap` 串行；`thenMany` 会丢元素 | 已完成 |
| L04 | 并发与顺序 | `concatMap`/`flatMap`/`merge`/`switchMap` 的区别，以及"顺序重要时用哪个" | 已完成 |
| L05 | 错误与超时 | `onErrorResume`/`onErrorMap`/`timeout`/`retry`/`retryWhen`，Agent 卡住怎么办 | 已完成 |
| L06 | 线程与调度 | `publishOn` 与 `subscribeOn` 到底改的是谁；阻塞调用必须丢到 `boundedElastic` | 已完成 |
| L07 | 背压 | 模型吐得比前端快时会发生什么，`limitRate` 与五种溢出策略 | 已完成 |
| L08 | 取消与清理 | `dispose`/`takeUntilOther`/`using`/`doFinally`，用户中途关页面怎么收尾 | 已完成 |
| L09 | 上下文与缓存 | `contextWrite`/`deferContextual`/`cache`/`share`/`transform` | 已完成 |
| L10 | 对照 AgentScope | 把十课的知识点逐个映射到 `ReActAgent` 的真实代码上 | 已完成 |

## 四、怎么用这套 demo 学

1. **先跑，再看代码。** 每课输出都带时间线和线程名，先看输出猜"为什么是这个顺序"，再读源码里的注释验证。
2. **每课的注释里都有 `{@link}`。** 在 IDE 里点就能跳到 AgentScope 的真实类（`ReActAgent`、`AgentEventEmitter`、`CallableAgent` 等）。
3. **看源码时只问三个问题**：这条流被订阅了几次？它在哪个线程上跑？订阅取消后谁负责清理？十课讲完，这三个问题在 AgentScope 里都能立刻答上来。
