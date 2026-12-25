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

import java.time.LocalTime;
import java.time.format.DateTimeFormatter;

/**
 * 一条客服事件，对应 AgentScope 的 {@link io.agentscope.core.event.AgentEvent}。
 *
 * <p>刻意把"哪个线程发出的""什么时刻发出的"一起带上：学 Reactor 最容易糊涂的就是"这段代码到底在哪个线程跑"，事件自己带着答案，打印出来一眼就能看见。
 *
 * @param type 事件类型
 * @param text 事件内容
 * @param thread 产生这条事件的线程名
 * @param at 产生这条事件的时刻
 */
public record BotEvent(EventType type, String text, String thread, LocalTime at) {

    /** 只给毫秒，省得一行打印太长。 */
    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");

    /** 用"当前线程 + 当前时刻"造一条事件，调用点写起来最短。 */
    public static BotEvent of(EventType type, String text) {
        return new BotEvent(type, text, Thread.currentThread().getName(), LocalTime.now());
    }

    /** 打印成 `时刻 [线程] 类型 内容`，纵向对齐，方便扫时间线。 */
    @Override
    public String toString() {
        return "%s [%-18s] %-11s %s".formatted(TIME.format(at), thread, type, text);
    }
}
