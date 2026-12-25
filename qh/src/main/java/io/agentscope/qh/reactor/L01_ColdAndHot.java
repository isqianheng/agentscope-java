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

import io.agentscope.core.ReActAgent;
import io.agentscope.core.event.AgentEventEmitter;
import io.agentscope.qh.reactor.support.BotEvent;
import io.agentscope.qh.reactor.support.DemoLog;
import io.agentscope.qh.reactor.support.EventType;
import io.agentscope.qh.reactor.support.FakeModel;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

/**
 * 第 1 课：冷流与热流 —— Reactor 到底什么时候才开始干活？
 *
 * <h2>本课要建立的两个直觉</h2>
 * <ol>
 *   <li><b>Flux 不是数据，是"配方"。</b>拼好的 Flux 什么都不做，直到有人订阅（subscribe / block / StepVerifier）。
 *       这就是"响应式"里的"响应"：没有消费者，就没有计算。</li>
 *   <li><b>同一条 Flux 被订阅两次，默认会从头跑两遍。</b>这叫冷流。想让两个观察者看到同一份数据（同一条时间线），
 *       得用 {@link Sinks} 这样的热流。</li>
 * </ol>
 *
 * <h2>对应到 AgentScope</h2>
 * <ul>
 *   <li>{@link FakeModel#reply} 对应 {@link ReActAgent} 里的模型调用：返回一条 {@code Flux}，订阅一次就真调一次。</li>
 *   <li>{@link Sinks#many} 对应 {@link AgentEventEmitter}：把"事件"推进去，另一边 {@code subscribe} 就能看到；
 *       多个前端同时在线，看到的是同一条时间线。</li>
 * </ul>
 */
public class L01_ColdAndHot {

    public static void main(String[] args) {
        FakeModel.resetStats();
        reply();

        FakeModel.resetStats();
        DemoLog.title("L01 冷流与热流：Reactor 什么时候才开始干活？");

        coldDemo();
        hotDemo();
        replayDemo();

        DemoLog.section("小结");
        DemoLog.note("冷流 = 每个订阅者一条独立时间线，模型被订阅几次就调用几次（会重复花钱）");
        DemoLog.note("热流 = 所有订阅者共享同一条时间线，谁晚来谁错过（除非 replay 留了缓存）");
        DemoLog.note("AgentScope 的 streamEvents 是冷流，Sinks/AgentEventEmitter 是热流，两者经常配合使用");
    }

    /** 演示 {@link Flux#subscribe()} 与 {@link Flux#blockLast()} 的区别：前者发射后不管，后者等到这条流终止才返回。 */
    private static void reply() {
        Flux<BotEvent> reply = FakeModel.reply("我的订单到哪了？");

        // blockLast() = 订阅 + 阻塞到流结束（完成或出错），不需要 sleep 去撑住进程
        reply.doOnNext(event -> DemoLog.event("reply", event))
                .blockLast();

        DemoLog.note("blockLast() 返回时，TURN_END 一定已经打印过了");
    }


    /** 冷流：一条 Flux 被订阅两次，就完整跑两遍；两个用户看到的是各自独立的时间线。 */
    private static void coldDemo() {
        DemoLog.section("1. 冷流：同一条 Flux 订阅两次，模型就被调用两次");

        Flux<BotEvent> reply = FakeModel.reply("我的订单到哪了？");
        DemoLog.note("刚拼好 Flux，模型调用次数 = " + FakeModel.calls() + "：一行代码都没执行");

        DemoLog.note("用户 A 订阅：");
        reply.subscribe(event -> DemoLog.event("A", event));
        DemoLog.sleep(700);

        DemoLog.note("用户 B 也订阅同一条 Flux：");
        reply.subscribe(event -> DemoLog.event("B", event));
        DemoLog.sleep(2500);

        DemoLog.note("看时间线：B 不是接着 A 看，而是从 TURN_START 重新开始拿了一份新回答");
        DemoLog.note("两次订阅后模型被真实调用了 " + FakeModel.calls() + " 次 —— 冷流是会重复花钱的");
    }

    /**
     * 热流：{@link Sinks#many} 是一个"事件总线"，元素推进去之后，当前在线的订阅者立刻收到。
     *
     * <p>这里用 {@code multicast().directBestEffort()}：没有订阅者时推进去的元素直接被丢弃（并返回 {@code FAIL_ZERO_SUBSCRIBER}），
     * 这正是"直播间没人在看，主播照样在说"的语义。
     */
    private static void hotDemo() {
        DemoLog.section("2. 热流：Sinks 是事件总线，两个前端看同一条时间线");

        Sinks.Many<BotEvent> live = Sinks.many().multicast().directBestEffort();

        DemoLog.note("还没有订阅者，先推一条：" + live.tryEmitNext(BotEvent.of(EventType.SYSTEM, "9 号用户提问")));

        live.asFlux().subscribe(event -> DemoLog.event("网页前端", event));
        DemoLog.note("网页前端订阅后，再推一条："
                + live.tryEmitNext(BotEvent.of(EventType.SYSTEM, "10 号用户提问")));

        live.asFlux().subscribe(event -> DemoLog.event("手机前端", event));
        DemoLog.note("手机前端晚来一步，它只能看到之后发生的事");

        live.tryEmitNext(BotEvent.of(EventType.SYSTEM, "11 号用户提问"));
        live.tryEmitNext(BotEvent.of(EventType.TURN_END, "本轮结束"));

        DemoLog.note("两条订阅共用一条时间线：同一条事件只产生一次，两个前端各收到一份");
    }

    /** replay：迟到的订阅者能补看最近 n 条，相当于"进直播间先看 30 秒回放"。 */
    private static void replayDemo() {
        DemoLog.section("3. replay：迟到的订阅者能补看最近 n 条");

        Sinks.Many<BotEvent> history = Sinks.many().replay().limit(2);
        history.tryEmitNext(BotEvent.of(EventType.SYSTEM, "9 号用户提问"));
        history.tryEmitNext(BotEvent.of(EventType.SYSTEM, "10 号用户提问"));
        history.tryEmitNext(BotEvent.of(EventType.SYSTEM, "11 号用户提问"));
        DemoLog.note("订阅之前已经推了 3 条，replay().limit(2) 只留最近两条");

        history.asFlux().subscribe(event -> DemoLog.event("补看", event));
        DemoLog.note("订阅的一瞬间就把缓存的 2 条补发完了，没有等待");
    }
}
