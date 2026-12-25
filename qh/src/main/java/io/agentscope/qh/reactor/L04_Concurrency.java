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
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import reactor.core.publisher.Flux;

/**
 * 第四课：多条流怎么合到一起 —— concatMap / flatMap / merge / switchMap
 *
 * <p>前面的课一次只处理一条流。真实客服机器人要同时应付好几个请求，于是要用"把每条流映射成
 * 新流再合并"的运算符。它们的区别只有一个：<b>上游元素来得越来越快时，先来的那条流怎么办</b>。
 *
 * <ul>
 *   <li>{@code concatMap}：排队。等前一条流结束，才订阅下一条，顺序严格，总耗时是相加。
 *   <li>{@code flatMap}：并排。三条流同时跑，事件谁先好谁先出，顺序不可控，耗时是取最长的那条。
 *   <li>{@code merge}：并排，但用于"流已经在手上"的情况，{@code flatMap} 等价于 map 之后 merge。
 *   <li>{@code switchMap}：换台。新的来了立刻取消旧的，只保留最新那条。
 * </ul>
 *
 * <p>在 AgentScope 里：{@link io.agentscope.core.ReActAgent} 多个工具并发调用用
 * {@code flatMap}（工具互不依赖，并发快点），需要按顺序回填结果的地方用 {@code concatMap}；
 * 用户连发两句话时，新一轮对话要打断上一轮，就是 {@code switchMap} 的语义。
 */
public class L04_Concurrency {

    /** 三个用户问题，每个小节都用同样的三条流，方便对比。 */
    static final List<String> QUESTIONS = List.of("我的订单到哪了？", "能改地址吗？", "怎么开发票？");

    public static void main(String[] args) {
        DemoLog.title("L04 并发与顺序：concatMap / flatMap / merge / switchMap");
        concatMapDemo();
        flatMapDemo();
        mergeDemo();
        switchMapDemo();
        summary();
    }

    /**
     * {@code concatMap}：一个接一个。前一条流 {@code onComplete} 之后才订阅下一条，事件绝不交错。
     *
     * <p>单线程、严格顺序，所以三条 1 秒的回答加起来就是 3 秒多。
     */
    private static void concatMapDemo() {
        DemoLog.section("1. concatMap：排队执行，顺序严格（总耗时 ≈ 三条流相加）");
        long start = System.nanoTime();
        Flux.range(0, QUESTIONS.size())
                .concatMap(
                        index ->
                                FakeModel.reply(QUESTIONS.get(index))
                                        .doOnNext(event -> DemoLog.event("问" + (index + 1), event)))
                .blockLast();
        DemoLog.note("concatMap 总耗时 " + DemoLog.ms(start) + " ms：三条回答首尾相接，没有一处交错");
    }

    /**
     * {@code flatMap}：三条流立刻全部订阅，各自的 150ms 定时器并行跑，于是 TEXT 块交错出现。
     *
     * <p>注意第二次订阅的第一条 {@code TURN_START} 几乎和第一条流同时发出 —— 这不是顺序错乱，
     * 而是三条流本来就同时在跑。
     */
    private static void flatMapDemo() {
        DemoLog.section("2. flatMap：同时开跑，谁先好谁先出（总耗时 ≈ 最长的那条）");
        long start = System.nanoTime();
        Flux.range(0, QUESTIONS.size())
                .flatMap(
                        index ->
                                FakeModel.reply(QUESTIONS.get(index))
                                        .doOnNext(event -> DemoLog.event("问" + (index + 1), event)))
                .blockLast();
        DemoLog.note("flatMap 总耗时 " + DemoLog.ms(start) + " ms：省下的时间来自并发，代价是事件顺序不可控");
    }

    /**
     * {@code Flux.merge(a, b, c)}：手上已经有三条流时用它，效果和 {@code flatMap} 一样，都是同时订阅。
     *
     * <p>关系记这一句就够：{@code flatMap(f)} 等价于先 {@code map(f)} 再 {@code merge()}，
     * 区别只是 merge 不改变元素类型。
     */
    private static void mergeDemo() {
        DemoLog.section("3. merge：流已经在手上，直接并起来（和 flatMap 等价）");
        Flux<BotEvent> first =
                FakeModel.reply(QUESTIONS.get(0)).doOnNext(event -> DemoLog.event("问1", event));
        Flux<BotEvent> second =
                FakeModel.reply(QUESTIONS.get(1)).doOnNext(event -> DemoLog.event("问2", event));
        Flux<BotEvent> third =
                FakeModel.reply(QUESTIONS.get(2)).doOnNext(event -> DemoLog.event("问3", event));
        long start = System.nanoTime();
        Flux.merge(first, second, third).blockLast();
        DemoLog.note("merge 总耗时 " + DemoLog.ms(start) + " ms：三条流同时订阅，各自独立跑完");
    }

    /**
     * {@code switchMap}：每来一个新元素，就取消上一条内层流，只保留最新那条。
     *
     * <p>这里 {@code Flux.range(0, 3)} 是同步发完的，所以问1、问2 的 {@code TURN_START}
     * 在订阅瞬间就发出去了（已经交给下游，收不回来），但它们后面的 TEXT 块全被取消 ——
     * 只有一个空的 TURN_START，看不到任何回答。这正是"用户连发消息，只看最后一条"的效果。
     */
    private static void switchMapDemo() {
        DemoLog.section("4. switchMap：只保留最新一条（前一条被取消）");
        AtomicInteger cancelled = new AtomicInteger();
        Flux.range(0, QUESTIONS.size())
                .switchMap(
                        index ->
                                FakeModel.reply(QUESTIONS.get(index))
                                        .doOnCancel(cancelled::incrementAndGet)
                                        .doOnNext(event -> DemoLog.event("问" + (index + 1), event)))
                .blockLast();
        DemoLog.note("switchMap：前 2 条流被取消（doOnCancel 触发 " + cancelled.get() + " 次），只有问3 回答了");
    }

    /** 一张对照表，收尾用。 */
    private static void summary() {
        DemoLog.section("小结");
        DemoLog.note("concatMap  顺序严格、耗时相加 —— 结果要按顺序回填时用（多工具结果汇总）");
        DemoLog.note("flatMap    并发、乱序   —— 互不依赖的调用用（一次查订单又查物流）");
        DemoLog.note("merge      并发、乱序   —— 流已经在手上时用，等价于 flatMap 的第二步");
        DemoLog.note("switchMap  只留最新      —— 新请求要打断旧请求时用（用户连发、切换话题）");
        DemoLog.note("四者的区别只在“上游来得更快时，旧的那条流活还是死、活多久”");
    }
}
