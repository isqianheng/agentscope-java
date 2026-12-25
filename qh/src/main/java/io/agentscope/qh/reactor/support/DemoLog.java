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

/**
 * 控制台输出小工具：每一课都用它打标题、打旁白、打事件时间线。
 *
 * <p>Reactor 的行为是"时间 + 线程 + 信号"三件事，所以这里刻意把时刻和线程名都打出来：线程不是 main 时会自动加上 `[线程名]` 前缀，能直接看出"这段代码被谁跑起来了"。
 */
public final class DemoLog {

    private static final String MAIN = "main";

    private DemoLog() {}

    /** 打一课的大标题。 */
    public static void title(String text) {
        System.out.println();
        System.out.println("=".repeat(96));
        System.out.println("  " + text);
        System.out.println("=".repeat(96));
    }

    /** 打一节的小标题。 */
    public static void section(String text) {
        System.out.println();
        System.out.println("---- " + text + " " + "-".repeat(Math.max(0, 90 - text.length())));
    }

    /** 打一句旁白：以 `//` 开头，和真正的输出区分开；不在 main 线程上会自动标出线程名。 */
    public static void note(String text) {
        String thread = Thread.currentThread().getName();
        String tag = MAIN.equals(thread) ? "" : "[" + thread + "] ";
        System.out.println("    // " + tag + text);
    }

    /** 打一条聊天事件：左边是"谁看到的"，右边是事件自带的时间线。 */
    public static void event(String viewer, BotEvent event) {
        System.out.printf("    %-6s <== %s%n", viewer, event);
    }

    /** 点对点续一秒（本类只用在 main 里等异步结果，真正写业务别这么干）。 */
    public static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** 从某个 nanoTime 起点算到现在的毫秒数，用来演示"并行真的更快"。 */
    public static long ms(long fromNanos) {
        return (System.nanoTime() - fromNanos) / 1_000_000;
    }
}
