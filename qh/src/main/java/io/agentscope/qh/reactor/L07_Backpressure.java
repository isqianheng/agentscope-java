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

import io.agentscope.qh.reactor.support.DemoLog;
import java.util.concurrent.atomic.AtomicInteger;
import org.reactivestreams.Subscription;
import reactor.core.publisher.BaseSubscriber;
import reactor.core.publisher.Flux;
import reactor.core.publisher.FluxSink;
import reactor.core.scheduler.Schedulers;

/**
 * 第七课：背压 —— 生产者太快、消费者太慢时怎么办
 *
 * <p>Reactive Streams 的规则里，<b>订阅方用 {@code request(n)} 告诉上游"我还能吃 n 条"</b>，
 * 上游不许超发。这叫拉模型（pull-based）。生产者发得比下游要得快时，就产生了"背压"。
 *
 * <p>Reactor 的处理思路是先缓冲，缓冲也满了就要你选一个策略。策略可以在源头用
 * {@code Flux.create(..., OverflowStrategy.X)} 声明，也可以在下游用
 * {@code onBackpressureXxx()} 补救，效果一致：
 *
 * <ul>
 *   <li>{@code BUFFER} / {@code onBackpressureBuffer(n, 溢出回调)}：排队，一条不丢，代价是内存和延迟。
 *   <li>{@code DROP} / {@code onBackpressureDrop(丢弃回调)}：下游没要，立刻丢。
 *   <li>{@code LATEST} / {@code onBackpressureLatest()}：只留最新一条，旧的直接覆盖。
 *   <li>{@code ERROR}：不缓冲，超发直接抛 {@code OverflowException}。
 * </ul>
 *
 * <p>还有一个"客户端"手段：{@code limitRate(n)} 把下游"我全都要"的请求切成每批 n 条，
 * 让上游一次只吐一点。
 *
 * <p>在 AgentScope 里：模型是按 token 推的，正常情况下推得比前端渲染慢，不太会遇到背压；
 * 但一旦某个工具一次性返回巨大结果、或者前端渲染慢（比如 TTS 播放），就需要在这里选策略 ——
 * 是丢掉的旧事件（最新优先），还是拒绝并报错。
 */
public class L07_Backpressure {

    /** 一口气推多少条，模拟"模型瞬间吐完整个回答"。 */
    static final int BURST_SIZE = 50;

    public static void main(String[] args) {
        DemoLog.title("L07 背压：生产者太快怎么办");
        requestChopDemo();
        dropDemo();
        bufferDemo();
        latestDemo();
        overflowErrorDemo();
        summary();
    }

    /**
     * {@code limitRate(2)}：下游喊着"我全都要"，运算符把它切成每批 2 条往上要。
     *
     * <p>看 {@code doOnRequest} 打印的数字：上游从来没有被一次要走 7 条。
     */
    private static void requestChopDemo() {
        DemoLog.section("1. limitRate：把大请求切小（上游的 request 参数一目了然）");
        Flux.range(1, 7)
                .doOnRequest(request -> DemoLog.note("上游收到 request(" + request + ")"))
                .limitRate(2)
                .doOnNext(value -> DemoLog.note("下游处理 " + value))
                .blockLast();
        DemoLog.note("limitRate(2) 让上游一次吐 2 条，吐完再来要 —— 这就是「节流」");
    }

    /**
     * {@code onBackpressureDrop}：下游没要的立刻丢，丢的时候能记账。
     *
     * <p>这里生产者是一个独立线程，一口气推 50 条；消费者每 20ms 才要下一条，所以绝大多数
     * 都被丢掉了。{@code publishOn} 负责把生产和消费拆到两个线程，否则同线程下一推一取
     * 永远不可能超发。
     */
    private static void dropDemo() {
        DemoLog.section("2. DROP：下游不要的立刻丢（丢了多少能数出来）");
        AtomicInteger received = new AtomicInteger();
        burst(FluxSink.OverflowStrategy.DROP)
                // 预取量设小：让下游"慢慢吃"，生产端才有机会超发
                .publishOn(Schedulers.single(), 4)
                .doOnNext(value -> received.incrementAndGet())
                .subscribe(slowConsumer("DROP"));
        DemoLog.sleep(1500);
        DemoLog.note("50 条里只处理了 " + received.get() + " 条，其余 " + (BURST_SIZE - received.get()) + " 条被丢弃");
    }

    /**
     * 缓冲策略 {@code OverflowStrategy.BUFFER}：上游发多少都先接着，下游慢慢取，一条不丢。
     *
     * <p>代价是内存和延迟：50 条全到齐了，但最后一条晚了近 1 秒。数据不能丢时选它，
     * 数据能丢时别选它。
     */
    private static void bufferDemo() {
        DemoLog.section("3. BUFFER：全缓冲，一条不丢，代价是延迟和内存");
        AtomicInteger received = new AtomicInteger();
        burst(FluxSink.OverflowStrategy.BUFFER)
                .publishOn(Schedulers.single(), 4)
                .doOnNext(value -> received.incrementAndGet())
                .subscribe(slowConsumer("BUFFER"));
        DemoLog.sleep(1500);
        DemoLog.note("50 条全部收到（" + received.get() + " 条），只是被排队拖慢了");
    }

    /**
     * 最新策略 {@code OverflowStrategy.LATEST}：只保留最新一条，旧的被覆盖。
     *
     * <p>适合"过期信息无意义"的场景：物流位置、模型生成的最新一段文字。
     */
    private static void latestDemo() {
        DemoLog.section("4. LATEST：只留最新一条（收到的大多是最末尾的值）");
        AtomicInteger received = new AtomicInteger();
        burst(FluxSink.OverflowStrategy.LATEST)
                .publishOn(Schedulers.single(), 4)
                .doOnNext(value -> received.incrementAndGet())
                .subscribe(slowConsumer("LATEST"));
        DemoLog.sleep(1500);
        DemoLog.note("只处理了 " + received.get() + " 条，而且拿到的都是靠后的新值");
    }

    /**
     * 不设策略、缓冲又装不下时，Reactor 默认让 {@code sink.next} 抛
     * {@code reactor.core.Exceptions$OverflowException: Could not emit value due to lack of requests}。
     *
     * <p>这里把 {@code publishOn} 的预取量设成 8，生产 1000 条，很快就会撞上这条线。
     */
    private static void overflowErrorDemo() {
        DemoLog.section("5. 不兜底：缓冲满了直接 OverflowException");
        Flux.create(
                        sink -> {
                            Thread producer =
                                    new Thread(
                                            () -> {
                                                try {
                                                    for (int i = 1; i <= 1000; i++) {
                                                        sink.next(i);
                                                    }
                                                    sink.complete();
                                                } catch (Throwable error) {
                                                    DemoLog.note("生产线程被拒：" + error.getClass().getSimpleName());
                                                }
                                            },
                                            "producer-error");
                            producer.start();
                        },
                        FluxSink.OverflowStrategy.ERROR)
                .publishOn(Schedulers.single(), 8)
                .subscribe(
                        value -> {},
                        error ->
                                DemoLog.note(
                                        "下游收到：" + error.getClass().getSimpleName() + " —— " + error.getMessage()));
        DemoLog.sleep(300);
        DemoLog.note("这就是「生产快于消费又没给策略」的默认结局：报错，而不是默默丢数据");
    }

    /**
     * 生产者：另起线程一口气推 {@link #BURST_SIZE} 条。
     *
     * <p>引用一个独立线程是故意的 —— 如果生产在同线程同步推，生产者会被消费者拖慢，
     * 根本造不出"超发"的局面。
     */
    private static Flux<Integer> burst(FluxSink.OverflowStrategy strategy) {
        return Flux.create(
                sink -> {
                    Thread producer =
                            new Thread(
                                    () -> {
                                        for (int i = 1; i <= BURST_SIZE; i++) {
                                            if (sink.isCancelled()) {
                                                return;
                                            }
                                            sink.next(i);
                                        }
                                        sink.complete();
                                    },
                                    "producer");
                    producer.start();
                },
                strategy);
    }

    /**
     * 慢消费者：一次只 request(1)，处理完再要下一条，每条睡 20ms。
     *
     * <p>直接继承 {@link BaseSubscriber} 是为了把 {@code request(n)} 摆在明面上 ——
     * {@code subscribe(Consumer)} 那种写法其实是替你 request(Long.MAX_VALUE)。
     */
    private static BaseSubscriber<Integer> slowConsumer(String label) {
        return new BaseSubscriber<Integer>() {
            @Override
            protected void hookOnSubscribe(Subscription subscription) {
                DemoLog.note(label + " 订阅完成，先要 1 条");
                request(1);
            }

            @Override
            protected void hookOnNext(Integer value) {
                DemoLog.note(label + " 处理第 " + value + " 条");
                DemoLog.sleep(20);
                request(1);
            }

            @Override
            protected void hookOnError(Throwable error) {
                DemoLog.note(label + " 出错：" + error.getClass().getSimpleName() + " " + error.getMessage());
            }

            @Override
            protected void hookOnComplete() {
                DemoLog.note(label + " 正常结束");
            }
        };
    }

    /** 收尾。 */
    private static void summary() {
        DemoLog.section("小结");
        DemoLog.note("limitRate(n)     切成小批，让上游少吐一点（客户端背压）");
        DemoLog.note("DROP             下游不要就丢，最省内存，但会丢数据");
        DemoLog.note("BUFFER           一条不丢，代价是内存和延迟（队列默认 256）");
        DemoLog.note("LATEST           只留最新一条，适合过期即无意义的数据");
        DemoLog.note("ERROR            不缓冲，超发直接 OverflowException");
        DemoLog.note("默认缓冲大小是 256（Queues.SMALL_BUFFER_SIZE），超了就看策略");
    }
}
