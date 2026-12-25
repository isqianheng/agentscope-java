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

import io.agentscope.core.event.AgentEvent;

/**
 * 一轮客服对话中会出现的事件类型，是 {@link AgentEvent} 的极简版。
 *
 * <p>看 AgentScope 源码时，把这里的 {@link BotEvent} 换成 {@link AgentEvent}、把 {@link FakeModel} 换成真正的模型调用，流水线的形状完全一样。
 *
 * <p>一轮对话的时间顺序：{@link #TURN_START} → 若干 {@link #THINKING} / {@link #TEXT} →（可选）{@link #TOOL_CALL} 与 {@link #TOOL_RESULT} → {@link #TURN_END}。
 */
public enum EventType {

    /** 一轮开始：用户消息已经收下，机器人开始干活。 */
    TURN_START,

    /** 模型在思考（真正接大模型时，这里对应 thinking 流）。 */
    THINKING,

    /** 机器人决定调用一个工具，比如查订单。 */
    TOOL_CALL,

    /** 工具返回结果，结果会被塞回上下文给模型看。 */
    TOOL_RESULT,

    /** 回答的一个片段：流式输出时一次只到一小块。 */
    TEXT,

    /** 一轮结束，可以出餐（交付给用户）了。 */
    TURN_END,

    /** 旁白：不是机器人产生的事件，只用来解释 demo 发生了什么。 */
    SYSTEM
}
