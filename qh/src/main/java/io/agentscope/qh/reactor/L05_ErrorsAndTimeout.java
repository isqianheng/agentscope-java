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
import java.util.concurrent.atomic.AtomicInteger;
import reactor.core.publisher.Flux;
import reactor.util.retry.Retry;

/**
 * 第五课：错误与超时 —— 模型挂了、太慢了，流怎么体面收场
 *
 * <p>Reactor 里错误也是信号：{@code onError} 会一路往下传，直到有人处理它，或者订阅方收到。
 * 所以"容错"就是在这条传播链上的某个位置放一个兜底运算符。
 *
 * <ul>
 *   <li>{@code onErrorReturn(值)}：出错就发一个值，然后正常结束 —— 最省事。
 *   <li>{@code onErrorResume(错误 → 新流)}：出错就换一整条流 —— 能力最强，也能再次调用模型。
 *   <li>{@code onErrorMap(错误 → 新错误)}：不处理，只换个说法往上传 —— 分层项目里常见。
 *   <li>{@code timeout(时长)}：超过时间没动静就报 {@code TimeoutException} —— 超时本身也是一种错误。
 *   <li>{@code retry(n)} / {@code retryWhen(Retry.backoff(...))}：整体重来，后者带退避。
 * </ul>
 *
 * <p>在 AgentScope 里：{@link io.agentscope.core.ReActAgent} 的流式输出用
 * {@code onErrorResume} 把模型异常翻译成一条错误事件给前端，用 {@code timeout} 防止某个模型
 * 卡住整轮对话；模型厂商 SDK 的异常（限流、超时）再在这里 {@code onErrorMap} 成统一异常。
 */
public class L05_ErrorsAndTimeout {

    /** 所有小节都用同一个问题，方便对比。 */
    static final String QUESTION = "我的订单到哪了？";

    public static void main(String[] args) {
        DemoLog.title("L05 错误与超时：模型挂了 / 太慢了怎么办");
        onErrorReturnDemo();
        onErrorResumeDemo();
        onErrorMapDemo();
        timeoutDemo();
        retryDemo();
        backoffDemo();
        summary();
    }

    /**
     * {@code onErrorReturn}：把错误替换成一个值，然后正常结束。
     *
     * <p>适合"兜一句话术就行"的场景。注意流的形状没变：前端拿到的仍然是一串事件，
     * 只是最后一个是 SYSTEM 气泡，而不是抛异常。
     */
    private static void onErrorReturnDemo() {
        DemoLog.section("1. onErrorReturn：出错就发一条固定事件，然后正常结束");
        FakeModel.failing(QUESTION)
                .onErrorReturn(BotEvent.of(EventType.SYSTEM, "抱歉，客服小蜜开小差了，请稍后再试"))
                .doOnNext(event -> DemoLog.event("前端", event))
                .blockLast();
        DemoLog.note("前端没写 try-catch，只看到一个兜底气泡 —— 错误被运算符吞掉并转成了数据");
    }

    /**
     * {@code onErrorResume}：把错误换成另一条流，可以继续流式输出，也可以"再试另一个模型"。
     *
     * <p>和 {@code onErrorReturn} 的区别：返回值有值，这里返回的是流，能发任意多个事件。
     */
    private static void onErrorResumeDemo() {
        DemoLog.section("2. onErrorResume：出错就换一整条流（能继续流式输出）");
        FakeModel.failing(QUESTION)
                .onErrorResume(
                        error -> {
                            DemoLog.note("捕获到 " + error.getClass().getSimpleName() + "：" + error.getMessage());
                            return Flux.just(
                                    BotEvent.of(EventType.SYSTEM, "已转人工"),
                                    BotEvent.of(EventType.TEXT, "人工坐席会在 1 分钟内联系您"));
                        })
                .doOnNext(event -> DemoLog.event("兜底", event))
                .blockLast();
        DemoLog.note("同一个位置也能写成 onErrorResume(err -> 换备用模型.reply(问题))，即自动降级");
    }

    /**
     * {@code onErrorMap}：不改行为，只换异常类型和文案，让上层（controller、网关）统一处理。
     *
     * <p>第二个参数保留原始异常作为 cause，日志里还能看到真正的 503。
     */
    private static void onErrorMapDemo() {
        DemoLog.section("3. onErrorMap：换成业务异常，交给上层统一处理");
        try {
            FakeModel.failing(QUESTION)
                    .onErrorMap(error -> new IllegalStateException("模型调用失败，traceId=abc-123", error))
                    .doOnError(error -> DemoLog.note("日志里记一笔：" + error.getMessage()))
                    .blockLast();
        } catch (RuntimeException error) {
            DemoLog.note("上层收到 " + error.getClass().getSimpleName() + "：" + error.getMessage());
            DemoLog.note("cause 仍是原始异常：" + error.getCause().getMessage());
        }
    }

    /**
     * {@code timeout}：在指定时长内没有新事件就抛 {@code TimeoutException}。
     *
     * <p>超时后 Reactor 会主动取消上游订阅 —— 这正是"模型卡住时我们能停掉它"的原因，
     * 十二课会从被取消方的角度再看一次这个动作。
     */
    private static void timeoutDemo() {
        DemoLog.section("4. timeout：模型 2 秒才开口，等 800ms 就判超时");
        FakeModel.slow(QUESTION)
                .timeout(Duration.ofMillis(800))
                .onErrorResume(
                        error ->
                                Flux.just(
                                        BotEvent.of(EventType.SYSTEM, "模型响应超时，已切换到兜底话术")))
                .doOnNext(event -> DemoLog.event("前端", event))
                .blockLast();
        DemoLog.note("timeout 也是错误信号，所以照样用 onErrorResume 兜底；上游此时已被取消");
    }

    /**
     * {@code retry(n)}：整个流从头重新订阅，最多重试 n 次。
     *
     * <p>这里的"不稳定模型"前两次订阅失败、第三次成功。注意重试会重新发出已经发过的事件，
     * 所以前端可能看到两个 TURN_START —— 真实项目里要么在更外层重试，要么在下游去重。
     */
    private static void retryDemo() {
        DemoLog.section("5. retry：失败就整体重来（模拟前两次失败）");
        AtomicInteger attempts = new AtomicInteger();
        Flux<BotEvent> flaky =
                Flux.defer(
                        () ->
                                attempts.incrementAndGet() <= 2
                                        ? FakeModel.failing(QUESTION)
                                        : FakeModel.reply(QUESTION));
        flaky.retry(2)
                .doOnNext(event -> DemoLog.event("重试后", event))
                .blockLast();
        DemoLog.note("retry(2) 表示失败后最多再试 2 次；实际共尝试 " + attempts.get() + " 次");
    }

    /**
     * {@code retryWhen(Retry.backoff(...))}：带退避的重试，失败后等一会儿再来，避免把下游打爆。
     *
     * <p>{@code Retry.backoff(2, 200ms)} = 最多 2 次，间隔从 200ms 开始翻倍，上限 400ms。
     * 生产里还会配 {@code filter}（只对 5xx 和超时重试，4xx 不重试）和 {@code max}。
     */
    private static void backoffDemo() {
        DemoLog.section("6. retryWhen(Retry.backoff)：带退避的重试");
        AtomicInteger attempts = new AtomicInteger();
        Flux<BotEvent> flaky =
                Flux.defer(
                        () ->
                                attempts.incrementAndGet() <= 1
                                        ? FakeModel.failing(QUESTION)
                                        : FakeModel.reply(QUESTION));
        long start = System.nanoTime();
        flaky.retryWhen(Retry.backoff(2, Duration.ofMillis(200)).maxBackoff(Duration.ofMillis(400)))
                .doOnNext(event -> DemoLog.event("退避后", event))
                .blockLast();
        DemoLog.note("共尝试 " + attempts.get() + " 次，耗时 " + DemoLog.ms(start) + " ms（含 200ms 退避等待）");
    }

    /** 收尾。 */
    private static void summary() {
        DemoLog.section("小结");
        DemoLog.note("onErrorReturn  出错给一个值     最省事，适合只需要一句兜底话术");
        DemoLog.note("onErrorResume  出错换一条流     能力最强，能降级到备用模型、能继续流式输出");
        DemoLog.note("onErrorMap     只换异常类型     分层项目里给上层统一的异常出口");
        DemoLog.note("timeout        没动静就报错     超时也是错误，上游会被取消");
        DemoLog.note("retry/backoff  整体重来         会重发已发出的事件，注意下游去重");
    }
}
