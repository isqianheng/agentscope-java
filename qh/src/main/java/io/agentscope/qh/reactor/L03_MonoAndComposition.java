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
package io.agentscope.qh.reactor;

import io.agentscope.core.agent.CallableAgent;
import io.agentscope.qh.reactor.support.BotEvent;
import io.agentscope.qh.reactor.support.DemoLog;
import io.agentscope.qh.reactor.support.EventType;
import io.agentscope.qh.reactor.support.FakeModel;
import io.agentscope.qh.reactor.support.LogisticsService;
import io.agentscope.qh.reactor.support.OrderService;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.function.Tuple2;

/**
 * 第 3 课：Mono 是"只有一个值"的 Flux，以及怎么把几段流拼成一轮对话。
 *
 * <h2>本课要建立的两个直觉</h2>
 * <ol>
 *   <li><b>Mono = 0 或 1 个值的 Flux。</b>查订单、调模型、存数据库这类"要么给一个结果、要么什么都没有"的操作，都返回 {@code Mono}；
 *       而流式回答这类"会来很多个"的，用 {@code Flux}。两者可以用 {@code flatMapMany} / {@code concatWith} 互相接。</li>
 *   <li><b>拼接方式决定执行顺序。</b>{@link Mono#zip} 是"同时发车，都到齐才组装"（并行），{@code flatMap} 是"上一站到了再去下一站"（串行）。
 *       本课用 300ms 的订单查询和 500ms 的物流查询把差别量出来。</li>
 * </ol>
 *
 * <h2>对应到 AgentScope</h2>
 * <ul>
 *   <li>{@link CallableAgent#call} 返回 {@code Mono<Msg>}：一轮问答的最终结果，就是"一个值"。</li>
 *   <li>{@code ReActAgent} 的 reasoning/acting 两步，就是把 {@code Mono} 串成链：想一步 → 查一次 → 再想一步。</li>
 *   <li>{@code Mono<Void>} 在 AgentScope 里到处都是：存状态、清上下文、通知外部，只关心"做完"，不关心"返回值"。</li>
 * </ul>
 */
public class L03_MonoAndComposition {

    public static void main(String[] args) {
        DemoLog.title("L03 Mono 与拼接：一轮对话是怎么串起来的");

        monoDemo();
        parallelVsSerialDemo();
        emptyDemo();
        monoToFluxDemo();
        monoVoidDemo();
        deferDemo();

        DemoLog.section("小结");
        DemoLog.note("Mono 是 0 或 1 个值，用 block() 拿结果；没有值时 block() 返回 null（不是异常）");
        DemoLog.note("zip 并行、都到齐才组装；flatMap 串行、上一步的值是下一步的入参");
        DemoLog.note("switchIfEmpty 处理「查不到」；flatMapMany 把 1 个值铺成 N 个值；thenMany 会丢掉前面的值");
        DemoLog.note("Mono<Void> 是「没有值只代表完成」；defer 让每次订阅都重新执行");
    }

    /** Mono 的基础形态：0 个值、1 个值、用 block() 取值。 */
    private static void monoDemo() {
        DemoLog.section("1. Mono：0 或 1 个值");

        Mono<String> none = Mono.empty();
        Mono<String> one = Mono.just("订单 A12345");

        DemoLog.note("Mono.empty().block() = " + none.block() + "（没有值，返回 null，但不报错）");
        DemoLog.note("Mono.just(...).block() = " + one.block());
        DemoLog.note("block() 会阻塞当前线程直到有结果 —— 只在 main 或测试里用，业务代码里禁止");
    }

    /** 两个查询：zip 并行 vs flatMap 串行，用耗时直接量出来。 */
    private static void parallelVsSerialDemo() {
        DemoLog.section("2. 两个查询：zip 并行 和 flatMap 串行，差多少？");

        long zipStart = System.nanoTime();
        Mono<Tuple2<OrderService.Order, LogisticsService.Logistics>> zipped =
                Mono.zip(OrderService.find("A12345"), LogisticsService.query("A12345"));
        zipped.doOnSuccess(
                        pair -> {
                            DemoLog.note("zip 拿到：" + pair.getT1().summary());
                            DemoLog.note("zip 拿到：" + pair.getT2().summary());
                            DemoLog.note("zip 总耗时 " + DemoLog.ms(zipStart) + " ms（300ms 和 500ms 同时在跑）");
                        })
                .block();

        long flatMapStart = System.nanoTime();
        OrderService.find("A12345")
                .flatMap(order -> LogisticsService.query(order.id()))
                .doOnSuccess(
                        logistics -> {
                            DemoLog.note("flatMap 拿到：" + logistics.summary());
                            DemoLog.note(
                                    "flatMap 总耗时 " + DemoLog.ms(flatMapStart) + " ms（先 300ms 再 500ms，串起来了）");
                        })
                .block();

        DemoLog.note("总结：zip 只等最慢的那个（500ms 左右），flatMap 要等两个加起来（800ms 左右）");
        DemoLog.note("拿时间用并行，拿数据依赖用串行 —— 后者必须等前一个的值才能发下一个请求");
        DemoLog.note("注意：zip 里任何一边变成空，整个 zip 也会变空（第四课细讲）");
    }

    /** 查不到东西时：onComplete 但没有 onNext，用 switchIfEmpty 兜底。 */
    private static void emptyDemo() {
        DemoLog.section("3. 空结果：查不到订单时怎么兜底");

        String fallback = "没有查到订单，请提供订单号";

        Mono<String> answer =
                OrderService.find("B00000")
                        .map(OrderService.Order::summary)
                        .switchIfEmpty(Mono.just(fallback));
        DemoLog.note("查不到的订单走 switchIfEmpty 兜底：" + answer.block());

        Mono<String> same =
                OrderService.find("B00000").map(OrderService.Order::summary).defaultIfEmpty(fallback);
        DemoLog.note("defaultIfEmpty 效果一样，只是它是「给个默认值」而不是「换一条流」：" + same.block());
    }

    /** 把一个 Mono 铺回事件流，再接上模型回答。 */
    private static void monoToFluxDemo() {
        DemoLog.section("4. flatMapMany / concatWith / thenMany：把 Mono 接回事件流");

        Flux<BotEvent> toolEvents =
                OrderService.find("A12345")
                        .flatMapMany(
                                order ->
                                        Flux.just(
                                                BotEvent.of(EventType.TOOL_CALL, "调用工具：查询订单 " + order.id()),
                                                BotEvent.of(EventType.TOOL_RESULT, order.summary())));

        DemoLog.note("用 concatWith：先播工具事件，再播模型回答，两段都保留");
        toolEvents.concatWith(FakeModel.reply("订单 A12345 到哪了"))
                .subscribe(event -> DemoLog.event("前端", event));
        DemoLog.sleep(2500);

        DemoLog.note("用 thenMany：等于「前面的元素我不要，等它完成就行」—— 工具事件会被吞掉");
        toolEvents.thenMany(FakeModel.reply("订单 A12345 到哪了"))
                .subscribe(event -> DemoLog.event("thenMany", event));
        DemoLog.sleep(2500);
    }

    /** Mono<Void>：没有值，只代表"这件事做完了"。 */
    private static void monoVoidDemo() {
        DemoLog.section("5. Mono<Void>：没有值，只代表「做完了」");

        Object nothing = saveSession("A12345").block();
        DemoLog.note("Mono<Void>.block() 返回 " + nothing + " —— 它连 null 都不给你，就是「没有值」");

        DemoLog.note("接在流末尾：回答播完之后，才写会话记录");
        FakeModel.reply("您的订单预计明天送达")
                .then(saveSession("A12345"))
                .subscribe(
                        value -> DemoLog.note("不会走到这里，因为没有值"),
                        error -> DemoLog.note("出错：" + error.getMessage()),
                        () -> DemoLog.note("整条链路完成：回答播完 → 会话落库"));
        DemoLog.sleep(2500);
    }

    /** 模拟"会话落库"：100ms 的写入，返回 Mono<Void>。 */
    private static Mono<Void> saveSession(String orderId) {
        return Mono.delay(Duration.ofMillis(100))
                .doOnNext(tick -> DemoLog.note("把会话 " + orderId + " 写进数据库…"))
                .then();
    }

    /** defer：装配时不执行，订阅时才执行，所以每次订阅都重新读一遍世界。 */
    private static void deferDemo() {
        DemoLog.section("6. Mono.defer：装配时不执行，订阅时才执行");

        AtomicInteger eagerCounter = new AtomicInteger();
        AtomicInteger lazyCounter = new AtomicInteger();

        Mono<Integer> eager = Mono.just(eagerCounter.incrementAndGet());
        DemoLog.note("Mono.just 构造完，counter = " + eagerCounter.get() + "（参数在装配时就算好了）");

        Mono<Integer> lazy = Mono.defer(() -> Mono.just(lazyCounter.incrementAndGet()));
        DemoLog.note("Mono.defer 构造完，counter = " + lazyCounter.get() + "（还是 0，什么都没发生）");

        lazy.subscribe(value -> DemoLog.note("第一次订阅，拿到 " + value));
        lazy.subscribe(value -> DemoLog.note("第二次订阅，拿到 " + value));
        DemoLog.note("所以 defer 里的 lambda 才是「真正的执行体」，一次订阅执行一次");
    }
}
