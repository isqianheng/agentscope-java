/*
 * Copyright 2024-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.agentscope.qh.reactor.support;

import io.agentscope.core.event.AgentEvent;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * 假大模型：本地、离线、确定性，用来代替 {@link AgentEvent} 的真实生产者。
 *
 * <p>它刻意做成"每 150ms 吐一个片段"的慢流，这样控制台上的时间线才有东西可看；真实模型是一次 HTTP 调用 + 逐 token 下发，形状完全一样。
 *
 * <p>关键是 {@link #reply} 里那层 {@link Flux#defer}：**方法被调用时什么都不发生**，只有一个订阅者出现时，才会真正"调一次模型"。这个设计让第一课能直接演示"冷流被订阅几次，模型就被调用几次"。
 */
public final class FakeModel {

    /** 相邻两个片段之间的间隔，模拟模型逐字蹦的延迟。 */
    public static final Duration CHUNK_DELAY = Duration.ofMillis(150);

    /** 模拟失败时，多久之后报错。 */
    public static final Duration FAIL_DELAY = Duration.ofMillis(250);

    /** 模拟"迟迟不回"时，模型要磨蹭多久才开口。 */
    public static final Duration SLOW_DELAY = Duration.ofSeconds(2);

    /** 真实模型调用次数：冷流每被订阅一次就 +1，对应真实场景里的 token 计费。 */
    private static final AtomicInteger MODEL_CALLS = new AtomicInteger();

    private FakeModel() {}

    /** 到目前为止"调了几次模型"。 */
    public static int calls() {
        return MODEL_CALLS.get();
    }

    /** 每课开头清零，方便各课独立讲自己的账。 */
    public static void resetStats() {
        MODEL_CALLS.set(0);
    }

    /**
     * 对一条用户消息生成流式回答（冷流，每次订阅都是全新的一轮）。
     *
     * <p>时间线：{@link EventType#TURN_START} → 若干 {@link EventType#TEXT}（每 150ms 一块）→ {@link EventType#TURN_END}。
     */
    public static Flux<BotEvent> reply(String userText) {
        return Flux.defer(
                () -> {
                    // defer 的 lambda 在这次订阅时才执行，所以每次订阅都会走到这里，计一次模型调用
                    MODEL_CALLS.incrementAndGet();
                    return Flux.concat(
                            Flux.just(BotEvent.of(EventType.TURN_START, "收到用户消息：" + userText)),
                            Flux.fromIterable(chunks(answerFor(userText)))
                                    .delayElements(CHUNK_DELAY)
                                    .map(chunk -> BotEvent.of(EventType.TEXT, chunk)),
                            // TURN_END 用 fromSupplier 现造：如果像上面那样直接 just，事件对象会在订阅时就被造好，时间戳会对不上
                            Mono.fromSupplier(() -> BotEvent.of(EventType.TURN_END, "本轮回答结束"))
                                    .flux());
                });
    }

    /**
     * 模拟一次模型故障：先发 {@link EventType#TURN_START}，250ms 后以错误结束，用来演示 {@code onError*} / {@code retry}。
     *
     * <p>真实世界里对应 503、限流、连接被重置 —— 都是"开了个头然后炸了"。
     */
    public static Flux<BotEvent> failing(String userText) {
        return Flux.concat(
                Flux.just(BotEvent.of(EventType.TURN_START, "收到用户消息：" + userText)),
                Mono.delay(FAIL_DELAY)
                        .then(Mono.error(new IllegalStateException("模型服务 503（假装）"))));
    }

    /**
     * 模拟"迟迟不回"：2 秒之后才开始正常回答，用来演示 {@code timeout} / {@code takeUntilOther}。
     *
     * <p>这里的 {@code thenMany} 正好是正确用法：前面的 {@code Mono.delay} 只负责等，没有值可丢。
     */
    public static Flux<BotEvent> slow(String userText) {
        return Mono.delay(SLOW_DELAY).thenMany(reply(userText));
    }

    /** 把一句话按 6 个字切块，让"流式输出"在控制台上一眼可见。 */
    public static List<String> chunks(String answer) {
        List<String> chunks = new ArrayList<>();
        for (int i = 0; i < answer.length(); i += 6) {
            chunks.add(answer.substring(i, Math.min(answer.length(), i + 6)));
        }
        return chunks;
    }

    /** 极简的"意图识别"：命中关键字就给对应答复，命中不了就转人工话术。 */
    public static String answerFor(String userText) {
        if (userText.contains("退货")) {
            return "退货请打开小蜜商城，在我的订单里点申请退货，48 小时内快递员会上门取件。";
        }
        if (userText.contains("订单") || userText.contains("快递") || userText.contains("物流")) {
            return "已为您查到订单 A12345，快件正在上海转运中心，预计明天 18 点前送达。";
        }
        return "您好，我是客服小蜜，请提供订单号，或描述一下您遇到的问题。";
    }
}
