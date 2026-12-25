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

import io.agentscope.qh.reactor.support.BlockingLegacyDao;
import io.agentscope.qh.reactor.support.DemoLog;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/**
 * 第六课：线程与调度器 —— 代码到底跑在哪个线程上
 *
 * <p>Reactor 默认<b>不换线程</b>：整个流跑在订阅发生的那个线程上。只有显式切换调度器，
 * 事件才会换线程流动。所以"异步"在 Reactor 里是一个动词，不是默认属性。
 *
 * <ul>
 *   <li>{@code publishOn(s)}：从它之后（下游）的操作符换到 {@code s} 上执行，可以在一串流里
 *       放好几个，分段切换。
 *   <li>{@code subscribeOn(s)}：从订阅动作到它之前（上游）的整体换到 {@code s} 上执行，
 *       不管放在链的哪个位置，效果都一样。
 * </ul>
 *
 * <p>常用调度器：
 *
 * <ul>
 *   <li>{@code Schedulers.parallel()}：固定几个线程，给 CPU 计算用，<b>严禁阻塞</b>。
 *   <li>{@code Schedulers.boundedElastic()}：可伸缩的线程池，专门给阻塞调用（老 JDBC、同步 SDK）。
 *   <li>{@code Schedulers.single()}：单线程，适合"必须串行执行"的活。
 * </ul>
 *
 * <p>在 AgentScope 里：{@link io.agentscope.core.ReActAgent} 的整条链路是异步的，模型 HTTP
 * 调用由底层客户端负责，通常不需要 {@code publishOn}；但一旦要接一个同步的工具（读文件的
 * SDK、老数据库），必须用 {@code subscribeOn(Schedulers.boundedElastic())} 把它挪开，
 * 否则会阻塞事件循环线程。
 */
public class L06_ThreadsAndSchedulers {

    public static void main(String[] args) {
        DemoLog.title("L06 线程与调度器：publishOn / subscribeOn");
        currentThreadDemo();
        publishOnDemo();
        subscribeOnDemo();
        blockingCallDemo();
        summary();
    }

    /** 不切换调度器时，订阅线程就是执行线程：所有回调都在 main 上。 */
    private static void currentThreadDemo() {
        DemoLog.section("1. 默认：不换线程，全部跑在订阅线程上");
        DemoLog.note("订阅发起线程：" + Thread.currentThread().getName());
        Flux.just("第一块", "第二块")
                .doOnSubscribe(subscription -> DemoLog.note("doOnSubscribe 线程：" + currentThreadName()))
                .doOnNext(value -> DemoLog.note("doOnNext 线程：" + currentThreadName() + " 值=" + value))
                .blockLast();
        DemoLog.note("没有调度器时，连定时器都在 parallel 线程上，但操作符回调仍在订阅线程");
    }

    /**
     * {@code publishOn}：只影响下游。同一个流里，它前面的回调在旧线程，后面的在新线程。
     *
     * <p>{@code publishOn} 内部有一个队列：上游往队列里放，下游从队列里取。这个队列正是
     * 第七课"背压"的主战场。
     */
    private static void publishOnDemo() {
        DemoLog.section("2. publishOn：下游换线程，上游不动");
        Flux.just("a", "b")
                .doOnNext(value -> DemoLog.note("publishOn 上游：" + currentThreadName()))
                .publishOn(Schedulers.boundedElastic())
                .doOnNext(value -> DemoLog.note("publishOn 下游：" + currentThreadName()))
                .blockLast();
        DemoLog.note("上游仍是 main，下游换成了 boundedElastic 池里的线程");
    }

    /**
     * {@code subscribeOn}：影响的是"谁去订阅上游"，所以上游的所有回调都换线程了；
     * 下游只是被动接收信号，因此也在这个线程上。
     *
     * <p>记忆法：{@code publishOn} 管"信号往下游走时换线程"，{@code subscribeOn} 管
     * "订阅请求往上游走时换线程"。
     */
    private static void subscribeOnDemo() {
        DemoLog.section("3. subscribeOn：连订阅动作一起换到上游");
        Flux.just("a")
                .doOnSubscribe(subscription -> DemoLog.note("subscribeOn 上游 doOnSubscribe：" + currentThreadName()))
                .doOnNext(value -> DemoLog.note("subscribeOn 上游 doOnNext：" + currentThreadName()))
                .subscribeOn(Schedulers.boundedElastic())
                .doOnNext(value -> DemoLog.note("subscribeOn 下游 doOnNext：" + currentThreadName()))
                .blockLast();
        DemoLog.note("整条流都在 boundedElastic 上跑，main 只是被 blockLast 挂住等结果");
    }

    /**
     * 把一段阻塞老代码包成 {@code Mono}，再用 {@code subscribeOn} 挪到弹性池。
     *
     * <p>关键点：{@code Mono.fromCallable} 里的代码在<b>订阅线程</b>上执行，光包一层不会变异步，
     * 必须配 {@code subscribeOn}（或 {@code publishOn}）才有意义。
     */
    private static void blockingCallDemo() {
        DemoLog.section("4. 阻塞老代码：fromCallable + subscribeOn(boundedElastic)");
        long start = System.nanoTime();
        Mono.fromCallable(() -> BlockingLegacyDao.lookup("A12345"))
                .subscribeOn(Schedulers.boundedElastic())
                .doOnNext(summary -> DemoLog.note("拿到：" + summary + "，总耗时 " + DemoLog.ms(start) + " ms"))
                .block();
        DemoLog.note("阻塞调用被隔离在弹性池，主线程只负责等 —— 事件循环不会被卡死");
    }

    private static String currentThreadName() {
        return Thread.currentThread().getName();
    }

    /** 收尾：一张选调度器的小表。 */
    private static void summary() {
        DemoLog.section("小结");
        DemoLog.note("publishOn    管下游    可以放多个，分段切换线程");
        DemoLog.note("subscribeOn  管上游    放在哪都一样，影响整条上游链");
        DemoLog.note("parallel       CPU 计算  线程数 = CPU 核数（本机 " + Runtime.getRuntime().availableProcessors() + "），禁止阻塞");
        DemoLog.note("boundedElastic 阻塞 IO   可伸缩，线程数有上限，队列很长");
        DemoLog.note("single         单线程    要求串行执行的场景");
    }
}
