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

import static org.assertj.core.api.Assertions.assertThat;

import io.agentscope.qh.reactor.support.BotEvent;
import io.agentscope.qh.reactor.support.EventType;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.core.Disposable;
import reactor.core.publisher.Sinks;
import reactor.test.StepVerifier;

/** 迷你 Agent 的端到端测试：事件顺序对、两个入口结果一致、发射器能感知没人听。 */
class L10_AgentWalkthroughTest {

    /**
     * 一轮对话必须从头到尾有序：开始 → 工具 → 文本 → 结束，且全程不出现兜底错误。
     *
     * <p>断言写在 {@code doOnNext} 里：整条流 {@code collectList} 后只剩一个元素，
     * 虚拟时间把它送到时断言自然执行，失败会以 {@code onError} 形式冒出来。
     */
    @Test
    @DisplayName("streamEvents：一整轮对话的事件顺序")
    void streamEventsEmitsWholeTurn() {
        StepVerifier.withVirtualTime(
                        () ->
                                L10_AgentWalkthrough.streamEvents("我的订单到哪了？")
                                        .collectList()
                                        .doOnNext(this::assertOrderedTurn))
                .thenAwait(Duration.ofSeconds(10))
                .expectNextCount(1)
                .verifyComplete();
    }

    /** 事件顺序与内容断言，单独抽出来方便定位失败点。 */
    private void assertOrderedTurn(List<BotEvent> events) {
        assertThat(events).isNotEmpty();
        assertThat(events.get(0).type()).isEqualTo(EventType.TURN_START);
        assertThat(events).anyMatch(event -> event.type() == EventType.TOOL_CALL);
        assertThat(events).anyMatch(event -> event.type() == EventType.TEXT);
        assertThat(events.get(events.size() - 1).type()).isEqualTo(EventType.TURN_END);
        assertThat(events).noneMatch(event -> event.type() == EventType.SYSTEM);
    }

    /** {@code call} 只保留文本：工具调用那些过程事件一个都不该漏出来。 */
    @Test
    @DisplayName("call：只拼文本，过程事件不外泄")
    void callReturnsOnlyText() {
        String answer = L10_AgentWalkthrough.call("我的订单到哪了？");
        assertThat(answer).isNotBlank().contains("订单");
        assertThat(answer).doesNotContain("工具调用");
    }

    /**
     * 没人订阅时继续 emit 必须失败 —— 这就是 Agent 判断「前端断了，别算了」的依据。
     *
     * <p>{@code directBestEffort} 是"有没有人听"最直接的表述：没人听就立刻失败，不缓存。
     */
    @Test
    @DisplayName("发射器：无订阅者时 emit 返回 FAIL_ZERO_SUBSCRIBER")
    void emitterFailsWithoutSubscriber() {
        Sinks.Many<String> emitter = Sinks.many().multicast().directBestEffort();
        Disposable subscription = emitter.asFlux().subscribe();
        assertThat(emitter.tryEmitNext("第一条")).isEqualTo(Sinks.EmitResult.OK);
        subscription.dispose();
        assertThat(emitter.tryEmitNext("第二条")).isEqualTo(Sinks.EmitResult.FAIL_ZERO_SUBSCRIBER);
    }
}
