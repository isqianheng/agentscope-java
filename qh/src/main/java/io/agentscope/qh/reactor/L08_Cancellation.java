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
import io.agentscope.qh.reactor.support.FakeModel;
import java.time.Duration;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * 第八课：取消与清理 —— 用户走了，模型还在算，怎么办
 *
 * <p>{@code subscribe()} 返回一个 {@link Disposable}，调用 {@code dispose()} 就相当于对着整条链
 * 喊"停"。这个取消信号会<b>逆着数据流往上游走</b>：定时器被取消、HTTP 流被关闭、缓冲被清空。
 *
 * <p>相关钩子：
 *
 * <ul>
 *   <li>{@code doOnCancel}：只有被取消时才触发。
 *   <li>{@code doFinally}：不管正常结束、出错还是取消都会触发，参数告诉你发生了什么。
 *   <li>{@code using(资源, 主体, 清理)}：打开和关闭自动配对，取消也会走清理。
 * </ul>
 *
 * <p>两种"结束"的写法：{@code takeUntilOther(另一条流)} 在另一条流发出第一个元素时结束自己，
 * 正好对应"用户又发了一句，打断当前回答"；{@code timeout} 也是同样机制（内部就是取消上游）。
 *
 * <p>在 AgentScope 里：前端断开连接、用户点"停止生成"，都会走到这条取消链上 ——
 * {@link io.agentscope.core.ReActAgent} 的流式输出会被取消，正在进行的模型请求随之中断，
 * 工具调用的清理逻辑（比如关闭临时文件、释放锁）也在这里收尾。
 */
public class L08_Cancellation {

    public static void main(String[] args) {
        DemoLog.title("L08 取消与清理：dispose / takeUntilOther / using");
        disposeDemo();
        interruptDemo();
        usingDemo();
        summary();
    }

    /**
     * {@code dispose()}：订阅方主动取消。
     *
     * <p>回答本来是每 150ms 一块，这里 500ms 就掐掉，所以只看到前面两块；
     * {@code doFinally} 打印的信号是 {@code CANCEL}。
     */
    private static void disposeDemo() {
        DemoLog.section("1. dispose：用户关页面，上游定时器全被拆掉");
        Flux<BotEvent> reply =
                FakeModel.reply("我的订单到哪了？")
                        .doOnNext(event -> DemoLog.event("前端", event))
                        .doFinally(signal -> DemoLog.note("流终结，信号 = " + signal));
        Disposable subscription = reply.subscribe();
        DemoLog.sleep(500);
        DemoLog.note("用户关掉页面 → dispose()");
        subscription.dispose();
        DemoLog.sleep(600);
        DemoLog.note("dispose 之后一条事件都没有：delayElements 的定时任务随订阅一起被取消");
    }

    /**
     * {@code takeUntilOther}：另一条流发出第一个元素时，自己立刻结束。
     *
     * <p>场景里"另一条流"是"用户又发了一条新消息"。模型本来要 2 秒才开口，1 秒就被打断，
     * 所以一条回答都没发出来 —— 省下的 token 是实打实的钱。
     */
    private static void interruptDemo() {
        DemoLog.section("2. takeUntilOther：用户发了新消息，打断当前回答");
        long start = System.nanoTime();
        FakeModel.slow("我的订单到哪了？")
                .takeUntilOther(Mono.delay(Duration.ofMillis(1000)))
                .doOnNext(event -> DemoLog.event("前端", event))
                .doOnComplete(() -> DemoLog.note("提前结束，耗时 " + DemoLog.ms(start) + " ms"))
                .blockLast();
        DemoLog.note("模型要 2 秒，1 秒就被打断：没有等答案，也没有继续占着连接");
    }

    /**
     * {@code Mono.using}：资源的打开、使用、关闭三件事绑在一起，取消也会走到关闭。
     *
     * <p>第二个例子更关键：主体是 {@code Mono.never()}（永远不结束），照样能在 dispose 时
     * 触发清理 —— 这就是"客户端断线也要释放会话"的实现方式。
     */
    private static void usingDemo() {
        DemoLog.section("3. using：资源打开/关闭自动配对（取消也关）");
        Mono<String> withResource =
                Mono.using(
                        () -> {
                            DemoLog.note("打开会话资源");
                            return "session-1";
                        },
                        session -> Mono.delay(Duration.ofMillis(200)).thenReturn("用 " + session + " 回答完毕"),
                        session -> DemoLog.note("关闭会话资源 " + session));
        DemoLog.note("正常结束：" + withResource.block());

        Mono<String> neverEnding =
                Mono.using(
                        () -> {
                            DemoLog.note("打开第二个会话");
                            return "session-2";
                        },
                        session -> Mono.never(),
                        session -> DemoLog.note("取消时关闭 " + session));
        Disposable subscription = neverEnding.subscribe();
        DemoLog.sleep(100);
        subscription.dispose();
        DemoLog.note("主体永远不结束，dispose 依然触发了清理");
    }

    /** 收尾：三个钩子的区别。 */
    private static void summary() {
        DemoLog.section("小结");
        DemoLog.note("doOnCancel   只在被取消时触发，适合打点「用户中途跑了」");
        DemoLog.note("doFinally    正常结束/出错/取消都触发，适合释放资源");
        DemoLog.note("using        打开与关闭自动配对，取消路径也覆盖（try-finally 的 Reactive 版）");
        DemoLog.note("takeUntilOther / timeout 都是「发生某事就取消上游」，只是触发条件不同");
    }
}
