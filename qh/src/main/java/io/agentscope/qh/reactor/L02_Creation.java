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

import io.agentscope.core.event.AgentEventEmitter;
import io.agentscope.qh.reactor.support.DemoLog;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

/**
 * 第 2 课：造数据 —— Flux 里的元素到底从哪来？
 *
 * <h2>本课要分清的两类数据源</h2>
 * <ul>
 *   <li><b>同步、装好就有：</b>{@link Flux#just}、{@link Flux#fromIterable}、{@link Flux#range}。
 *       数据在装配时就定死了，订阅后"一口气"全发出来，没有时间概念。</li>
 *   <li><b>异步、订阅后才动：</b>{@link Flux#interval}、{@link Flux#create}、{@link Flux#generate}、{@link Sinks}。
 *       数据来自定时器、外部 IO 或其他线程，这才有"流"的感觉。</li>
 * </ul>
 *
 * <h2>最容易踩的一个坑：defer</h2>
 * {@code Flux.just(expensiveCall())} 会在<b>装配时</b>就把参数算出来，压根没等一下；想"订阅时才执行"，必须包一层 {@link Flux#defer}。
 * AgentScope 里几乎所有返回 {@code Mono} 的服务方法都用了 defer，原因就在这里：让"调用方法"和"真正干活"分开，
 * 方法可以被安全地传来传去，真正干活只发生在订阅的那一刻。
 *
 * <h2>对应到 AgentScope</h2>
 * <ul>
 *   <li>{@link Flux#create} 对应消息通道（Channel）：外部 IM 来了一条消息，就 {@code sink.next(...)} 推进流水线。</li>
 *   <li>{@link Sinks} 对应 {@link AgentEventEmitter}：事件是"推"进来的，不是"拉"出来的。</li>
 *   <li>{@link Flux#generate} 对应一条同步的、逐条生成的事件序列，比如把一段完整回答切成流式片段。</li>
 * </ul>
 */
public class L02_Creation {

    public static void main(String[] args) {
        DemoLog.title("L02 造数据：Flux 里的元素从哪来？");

        staticDemo();
        intervalDemo();
        generateDemo();
        createDemo();
        deferDemo();
        sinksDemo();

        DemoLog.section("小结");
        DemoLog.note("just / fromIterable / range：装配时数据就定死，订阅后同步发完");
        DemoLog.note("interval：时间驱动的热数据源，默认跑在 parallel 线程池");
        DemoLog.note("generate：同步逐条生成，适合「把已有数据切成片」，没有时间间隔");
        DemoLog.note("create：手写异步生产者，必须自己处理取消与背压");
        DemoLog.note("defer：把「算数据」推迟到「订阅时」，每次订阅都重新读一遍世界");
        DemoLog.note("Sinks：唯一能把信号从外部线程推进流的入口，热流的源头");
    }

    /** 最朴素的数据源：装配时数据就定死，订阅后同步、瞬间发完。 */
    private static void staticDemo() {
        DemoLog.section("1. just / fromIterable / range：装好就有，订阅时同步发完");

        Flux<String> canned = Flux.just("您好", "我是客服小蜜", "请问有什么可以帮您");
        canned.subscribe(line -> DemoLog.note("话术：" + line));

        Flux.fromIterable(List.of("怎么退货", "怎么改地址", "发票怎么开"))
                .subscribe(question -> DemoLog.note("FAQ：" + question));

        Flux.range(1, 3).subscribe(index -> DemoLog.note("第 " + index + " 个排队中的会话"));

        DemoLog.note("三行输出在 subscribe 的那一瞬全部打完，中间没有任何等待");
    }

    /** interval：每 300ms 发一个递增的数字，是"定时轮询"的标准写法。 */
    private static void intervalDemo() {
        DemoLog.section("2. interval：定时轮询有没有新会话");

        // interval 从 0 开始计数；take(3) 让它在第 3 个之后主动完成，否则它会永远跑下去
        Flux.interval(Duration.ofMillis(300))
                .take(3)
                .subscribe(tick -> DemoLog.note("第 " + (tick + 1) + " 次轮询：有新会话吗？"));

        DemoLog.sleep(1100);
        DemoLog.note("注意线程名：interval 默认跑在 parallel 线程池上，不在 main 上");
    }

    /** generate：同步地"一条一条"生成，订阅后立刻吐完，适合把一段完整回答切成片段。 */
    private static void generateDemo() {
        DemoLog.section("3. generate：同步逐条生成（把完整回答切成流式片段）");

        Flux<String> typed =
                Flux.generate(
                        () -> 0,
                        (index, sink) -> {
                            if (index == 4) {
                                sink.complete(); // 发完 4 片，主动结束
                                return index;
                            }
                            sink.next("小蜜正在打字…（第 " + (index + 1) + " 片）");
                            return index + 1; // 返回下一次调用用的状态
                        });

        typed.subscribe(chunk -> DemoLog.note(chunk));
        DemoLog.note("subscribe 时同步吐完 4 条：generate 没有「时间」概念，只负责按需产生值");
    }

    /** create：把"外部世界的事件"桥接进流，能处理异步与背压，但取消/清理要自己写。 */
    private static void createDemo() {
        DemoLog.section("4. create：把 IM 网关的消息塞进流里（要自己处理取消）");

        Disposable gateway = messageGateway().subscribe(message -> DemoLog.note("客服收到：" + message));
        DemoLog.sleep(300);
        gateway.dispose(); // 用户关掉页面：订阅结束
        DemoLog.note("用户关掉页面 → dispose()，网关线程被叫停，不会泄漏");
        DemoLog.sleep(300);
    }

    /** 一条"外部消息网关"的流：自己起线程收消息，订阅者取消时自己收尾。 */
    private static Flux<String> messageGateway() {
        List<String> incoming = List.of("我的订单到哪了？", "能改地址吗？", "好的谢谢");
        return Flux.create(
                sink -> {
                    Thread worker =
                            new Thread(
                                    () -> {
                                        for (String message : incoming) {
                                            if (sink.isCancelled()) {
                                                return; // 订阅者已经走了，别再发了
                                            }
                                            DemoLog.sleep(200);
                                            sink.next(message);
                                        }
                                        sink.complete();
                                    },
                                    "im-gateway");
                    worker.start();
                    // 取消时必须自己停线程：Reactor 不知道你在外面起了什么东西
                    sink.onCancel(
                            () -> {
                                DemoLog.note("网关收到 onCancel，停掉收消息线程");
                                worker.interrupt();
                            });
                });
    }

    /** defer：装配时不执行，订阅时才执行；每次订阅都重新执行一遍。 */
    private static void deferDemo() {
        DemoLog.section("5. defer：装配时不执行，订阅时才执行");

        AtomicInteger eagerCounter = new AtomicInteger();
        AtomicInteger lazyCounter = new AtomicInteger();

        Flux<Integer> eager = Flux.just(eagerCounter.incrementAndGet());
        DemoLog.note("Flux.just 构造完，counter = " + eagerCounter.get() + "：参数在装配时就被算掉了");

        Flux<Integer> lazy = Flux.defer(() -> Flux.just(lazyCounter.incrementAndGet()));
        DemoLog.note("Flux.defer 构造完，counter = " + lazyCounter.get() + "：什么都没发生");

        eager.subscribe(value -> DemoLog.note("eager 订阅拿到 " + value));
        eager.subscribe(value -> DemoLog.note("eager 再订阅还是 " + value + "：装配时算好的旧快照"));

        lazy.subscribe(value -> DemoLog.note("lazy 第一次订阅拿到 " + value));
        lazy.subscribe(value -> DemoLog.note("lazy 第二次订阅拿到 " + value + "：每次订阅都重新算"));
    }

    /** Sinks：从外部把元素推进一条热流；unicast 只允许一个订阅者，并替它把元素排好队。 */
    private static void sinksDemo() {
        DemoLog.section("6. Sinks：从外部往流里推事件");

        // unicast = 只服务一个订阅者；onBackpressureBuffer = 订阅者还没来时先把元素排队
        Sinks.Many<String> mailbox = Sinks.many().unicast().onBackpressureBuffer();
        mailbox.tryEmitNext("离线消息：您的退款已到账");
        mailbox.tryEmitNext("离线消息：订单已发货");
        DemoLog.note("先推两条、再订阅，unicast 会替唯一的订阅者排队，不会丢");

        mailbox.asFlux().subscribe(message -> DemoLog.note("订阅者收到：" + message));

        mailbox.asFlux()
                .subscribe(
                        message -> DemoLog.note("不该出现"),
                        error -> DemoLog.note("第二个订阅者被拒绝：" + error.getMessage()));
    }
}
