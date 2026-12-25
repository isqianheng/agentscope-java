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
import io.agentscope.qh.reactor.support.OrderService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.util.context.Context;

/**
 * 第九课：Context 与缓存 —— 怎么把"当前是谁在调用"带进流里
 *
 * <p>Reactor 的流一旦切换调度器就换线程，{@code ThreadLocal} 立刻失效。于是 Reactor 提供了
 * {@link Context}：一个只读的、不可变的 Map，跟着<b>订阅链</b>走，谁在链上都能读到。
 *
 * <ul>
 *   <li>{@code contextWrite(Context.of(k, v))}：往 Context 里放值。写在链尾，值往上游传。
 *   <li>{@code Mono.deferContextual(ctx -> ...)}：在订阅时才读 Context，读得到就是有，读不到就是没有。
 * </ul>
 *
 * <p>缓存相关的三个工具：
 *
 * <ul>
 *   <li>{@code cache()}：第一次订阅真正执行，结果重放给后来的订阅者。
 *   <li>{@code replay().autoConnect()}：把冷流变成"共享一份"的热流，晚来的也能拿到历史。
 *   <li>{@code share()}：等价于 {@code publish().refCount(1)}，有人订阅才启动，没人就停。
 * </ul>
 *
 * <p>在 AgentScope 里：{@link io.agentscope.core.ReActAgent} 用
 * {@code Mono.deferContextual} 取 {@code RuntimeContext}（谁在调用、哪个会话），
 * 用 {@link io.agentscope.core.event.AgentEventEmitter} 往 Context 里写"事件发射器"，
 * 于是链上任何位置都能发射事件给前端 —— 这正是"不用改方法签名就能传上下文"的用法。
 */
public class L09_ContextAndCache {

    /** Context 的 key，生产代码里通常是个常量或枚举。 */
    static final String TRACE_KEY = "traceId";

    public static void main(String[] args) {
        DemoLog.title("L09 Context 与缓存：上下文怎么带、结果怎么复用");
        threadLocalDemo();
        contextDemo();
        cacheDemo();
        shareDemo();
        transformDemo();
        summary();
    }

    /** 先看反例：换线程之后 ThreadLocal 读不到值。 */
    private static void threadLocalDemo() {
        DemoLog.section("1. ThreadLocal 的坑：一换线程就读不到了");
        ThreadLocal<String> trace = new ThreadLocal<>();
        trace.set("trace-9527");
        Mono.fromCallable(() -> String.valueOf(trace.get()))
                .subscribeOn(Schedulers.boundedElastic())
                .doOnNext(value -> DemoLog.note("boundedElastic 线程读到 ThreadLocal = " + value))
                .block();
        DemoLog.note("切换调度器就是换线程，ThreadLocal 不会跟着走 —— 所以需要 Context");
    }

    /**
     * Context：写在链尾、读在上游。
     *
     * <p>因为订阅是从下游往上游发起的，{@code contextWrite} 放在链尾，值先被"写进订阅请求"，
     * 再随着订阅一路往上游传，上游的 {@code deferContextual} 才读得到。
     */
    private static void contextDemo() {
        DemoLog.section("2. Reactor Context：跟着整条流走的只读 Map");
        Mono<String> answer =
                Mono.deferContextual(
                                context -> {
                                    String traceId = context.getOrDefault(TRACE_KEY, "无");
                                    DemoLog.note("业务代码读到 traceId = " + traceId);
                                    return OrderService.find("A12345")
                                            .map(order -> order.summary() + "（trace=" + traceId + "）");
                                })
                        .contextWrite(Context.of(TRACE_KEY, "trace-9527"));
        DemoLog.note(answer.block());
        DemoLog.note("contextWrite 在链尾，值却从下游往上游传：上游的 deferContextual 才读得到");
    }

    /**
     * {@code cache()}：第一次订阅真跑，之后直接重放结果。
     *
     * <p>实测计数最直观：没有 cache 时两次订阅 = 两次真实查询；有 cache 时只有一次。
     */
    private static void cacheDemo() {
        DemoLog.section("3. cache：一次订阅，多次复用");
        AtomicInteger calls = new AtomicInteger();
        Mono<String> query =
                Mono.fromCallable(
                        () -> {
                            calls.incrementAndGet();
                            DemoLog.sleep(300);
                            return "订单 A12345 已发货";
                        });
        query.subscribe(value -> DemoLog.note("第一次订阅：" + value));
        query.subscribe(value -> DemoLog.note("第二次订阅：" + value));
        DemoLog.note("没有 cache：真实查询执行了 " + calls.get() + " 次");

        calls.set(0);
        Mono<String> cached = query.cache();
        cached.subscribe(value -> DemoLog.note("观众A：" + value));
        cached.subscribe(value -> DemoLog.note("观众B：" + value));
        DemoLog.note("用了 cache：真实查询只执行了 " + calls.get() + " 次，结果重放给第二个订阅者");
    }

    /**
     * {@code share()}：把冷流转成热流，多个订阅者共用同一份数据。
     *
     * <p>观众A 从头订阅；观众B 晚 400ms 加入，只能看到加入之后的事件 —— 因为热流不重放历史。
     * 想要晚来的也看到全部，就用 {@code replay().autoConnect()}。
     */
    private static void shareDemo() {
        DemoLog.section("4. share：冷流转热流，多人共享一份");
        Flux<BotEvent> shared = FakeModel.reply("我的订单到哪了？").share();
        Disposable first = shared.subscribe(event -> DemoLog.event("观众A", event));
        DemoLog.sleep(400);
        Disposable second = shared.subscribe(event -> DemoLog.event("观众B", event));
        DemoLog.sleep(1600);
        first.dispose();
        second.dispose();
        DemoLog.note("A 从头看；B 中途加入，只看到之后的事件（热流不重放历史）");
    }

    /**
     * {@code transform}：把一串公共操作符抽成函数复用。
     *
     * <p>它在装配期执行一次；如果里面要读 Context 或者每次订阅都需要重新装配，
     * 用 {@code transformDeferred}。
     */
    private static void transformDemo() {
        DemoLog.section("5. transform：把公共管道抽成函数");
        Function<Flux<BotEvent>, Flux<BotEvent>> audit =
                flux -> flux.doOnNext(event -> DemoLog.note("审计日志：" + event.type()));
        FakeModel.reply("我的订单到哪了？").transform(audit).blockLast();
        DemoLog.note("所有课里的 doOnNext(打印) 其实就是一路 transform，抽出来就是可复用的管道");
    }

    /** 收尾。 */
    private static void summary() {
        DemoLog.section("小结");
        DemoLog.note("contextWrite      往 Context 写值，写在链尾，值往上游传");
        DemoLog.note("deferContextual    订阅时读 Context，是唯一能读到它的方式");
        DemoLog.note("cache()            第一次真跑，结果重放（Mono/Flux 都有）");
        DemoLog.note("share()            多人共享、不重放历史，没人订阅就停");
        DemoLog.note("transform          装配期复用管道；需要每次重装用 transformDeferred");
        DemoLog.note("AgentScope 的 RuntimeContext 与事件发射器就是靠 Context 贯穿全链的");
    }
}
