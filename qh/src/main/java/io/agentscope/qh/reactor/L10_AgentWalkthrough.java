/*
 * Copyright 2024-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.agentscope.qh.reactor;

import io.agentscope.qh.reactor.support.BotEvent;
import io.agentscope.qh.reactor.support.DemoLog;
import io.agentscope.qh.reactor.support.EventType;
import io.agentscope.qh.reactor.support.FakeModel;
import java.time.Duration;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.util.context.Context;

/**
 * 第十课：串起来看 —— 用前面九课拼出一个"迷你 Agent"
 *
 * <p>这一课不再教新操作符，而是把前九课的组合方式原样摆出来，然后逐条对应到
 * {@link io.agentscope.core.ReActAgent} 的真实写法。看懂这个类，
 * {@code qh} 模块里 {@code ReActAgent.streamEvents}、{@code doCall}、
 * {@link io.agentscope.core.event.AgentEventEmitter} 的代码就不再陌生。
 *
 * <p>整轮对话 = 思考阶段 + 工具阶段 + 回答阶段，三段顺序拼接成一条流；
 * 对外两个入口共享同一条流：
 *
 * <ul>
 *   <li>{@code streamEvents}：原样往外发事件，给前端逐字显示。
 *   <li>{@code call}：同一条流只筛文本、拼成一句话，给不关心过程的调用方。
 * </ul>
 *
 * <p>这正是 AgentScope 保证「{@code call()} 与 {@code streamEvents()} 结果一致」的手法：
 * 不是两套逻辑，而是同一条管道的两种出口。
 */
public class L10_AgentWalkthrough {

    /** AgentScope 里对应 {@code RuntimeContext}，这里用 Context 里的 traceId 代替。 */
    static final String TRACE_KEY = "traceId";

    public static void main(String[] args) {
        DemoLog.title("L10 串起来：一个迷你 Agent 的完整流水线");
        streamEventsDemo();
        callDemo();
        emitterDemo();
        correspondence();
    }

    /** 入口一：流式事件。 */
    static void streamEventsDemo() {
        DemoLog.section("1. streamEvents：一条流装下整轮对话");
        streamEvents("我的订单到哪了？").doOnNext(event -> DemoLog.event("前端", event)).blockLast();
        DemoLog.note("前端拿到的就是这一串事件，逐条渲染即可");
    }

    /** 入口二：同步结果，复用同一条流。 */
    static void callDemo() {
        DemoLog.section("2. call：同一条流，只取文本拼成一句话");
        DemoLog.note("call() 返回：" + call("我的订单到哪了？"));
        DemoLog.note("两个入口共用 streamEvents，所以结果天然一致（不用写两遍逻辑）");
    }

    /**
     * 事件发射器：{@code Sinks.many} 就是 {@link io.agentscope.core.event.AgentEventEmitter} 的底子。
     *
     * <p>这里用 {@code directBestEffort}：没人订阅时 emit 直接失败，不会偷偷缓存。
     * 关键在最后一步 —— 前端断开后继续 tryEmitNext 会拿到 {@code FAIL_ZERO_SUBSCRIBER}，
     * 所以 Agent 内部必须检查发射结果，没人听了就别再算了（白烧 token）。
     */
    static void emitterDemo() {
        DemoLog.section("3. 事件发射器：Sinks.many 的典型用法");
        Sinks.Many<BotEvent> emitter = Sinks.many().multicast().directBestEffort();
        Flux<BotEvent> frontEnd =
                emitter.asFlux()
                        .doOnNext(event -> DemoLog.event("前端", event))
                        .doOnCancel(() -> DemoLog.note("前端断开，发射器应该停止"));
        Disposable subscription = frontEnd.subscribe();
        emitter.tryEmitNext(BotEvent.of(EventType.THINKING, "模型开始思考"));
        emitter.tryEmitNext(BotEvent.of(EventType.TEXT, "您好，"));
        subscription.dispose();
        Sinks.EmitResult result = emitter.tryEmitNext(BotEvent.of(EventType.TEXT, "还在说话"));
        DemoLog.note("前端断开后继续 emit，结果 = " + result + "（没人订阅了，应当停手）");
        emitter.tryEmitComplete();
    }

    /**
     * 整条管道：三段拼接 + 超时 + 兜底 + 清理，外面再挂 Context。
     *
     * <p>注意 {@code Flux.deferContextual} 包住整段：Context 只有在订阅之后才拿得到，
     * 而 {@code Flux.concat} 等构造动作发生在装配期，所以必须先 defer 再在回调里构造。
     */
    static Flux<BotEvent> streamEvents(String userText) {
        return Flux.deferContextual(
                        context -> {
                            String traceId = context.getOrDefault(TRACE_KEY, "无");
                            DemoLog.note("订阅发生，traceId = " + traceId);
                            return Flux.concat(
                                            thinkingPhase(userText),
                                            toolPhase(userText),
                                            answerPhase(userText))
                                    .timeout(Duration.ofSeconds(10))
                                    .onErrorResume(
                                            error ->
                                                    Flux.just(
                                                            BotEvent.of(
                                                                    EventType.SYSTEM,
                                                                    "服务异常：" + error.getMessage())))
                                    .doFinally(signal -> DemoLog.note("清理：信号 = " + signal));
                        })
                .contextWrite(Context.of(TRACE_KEY, "trace-9527"));
    }

    /** 入口二的实现：筛出文本事件，拼成一个字符串。 */
    static String call(String userText) {
        return streamEvents(userText)
                .filter(event -> event.type() == EventType.TEXT)
                .map(BotEvent::text)
                .collectList()
                .map(chunks -> String.join("", chunks))
                .block();
    }

    /** 思考阶段：两个事件，延迟发出。 */
    private static Flux<BotEvent> thinkingPhase(String userText) {
        return Flux.just(
                        BotEvent.of(EventType.TURN_START, "用户：" + userText),
                        BotEvent.of(EventType.THINKING, "先查订单状态"))
                .delayElements(Duration.ofMillis(150));
    }

    /** 工具阶段：等 300ms 再发两个事件，模拟一次真实的远程调用。 */
    private static Flux<BotEvent> toolPhase(String userText) {
        return Mono.delay(Duration.ofMillis(300))
                .thenMany(
                        Flux.just(
                                BotEvent.of(EventType.TOOL_CALL, "工具调用：OrderService.find(A12345)"),
                                BotEvent.of(EventType.TOOL_RESULT, "订单 A12345：无线耳机，已发货")));
    }

    /**
     * 回答阶段：按块吐字，最后补一个结束事件。
     *
     * <p>结束事件用 {@code Mono.fromSupplier} 而不用 {@code Mono.just}：{@code just} 的参数在
     * 装配期就计算完了，事件里的时间戳会"早于"前面那些文本块，看起来像是乱序。
     */
    private static Flux<BotEvent> answerPhase(String userText) {
        Flux<BotEvent> chunks =
                Flux.fromIterable(FakeModel.chunks(FakeModel.answerFor(userText)))
                        .map(chunk -> BotEvent.of(EventType.TEXT, chunk))
                        .delayElements(FakeModel.CHUNK_DELAY);
        return Flux.concat(
                chunks, Mono.fromSupplier(() -> BotEvent.of(EventType.TURN_END, "回答结束")));
    }

    /** 逐条对照真实源码，告诉读者接下来该去点哪里。 */
    private static void correspondence() {
        DemoLog.section("对应到 AgentScope 源码（可直接点开看）");
        DemoLog.note("streamEvents()      → ReActAgent.streamEvents：deferContextual + concat + timeout + onErrorResume");
        DemoLog.note("call()              → CallableAgent.call：同一条流 filter/map 出文本，保证与流式结果一致");
        DemoLog.note("emitterDemo()       → AgentEventEmitter：Sinks.many 包装，往 Context 里放");
        DemoLog.note("thinking/tool/answer → buildAgentStream 里的 concat：思考→工具→回答 三段拼接");
        DemoLog.note("delayElements 吐字  → 模型流式响应的逐块转发");
        DemoLog.note("doFinally/取消      → 前端断线时停止计算，释放会话资源");
        DemoLog.note("transform/中间件    → MiddlewareChain 把横切逻辑套在 Flux 上");
    }
}
