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

import static org.assertj.core.api.Assertions.assertThat;

import io.agentscope.qh.reactor.support.BotEvent;
import io.agentscope.qh.reactor.support.EventType;
import io.agentscope.qh.reactor.support.FakeModel;
import java.time.Duration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;
import reactor.test.StepVerifier;

/** 第 1 课的行为断言：冷流会重跑、热流会丢、replay 会补发。 */
class L01_ColdAndHotTest {

    @BeforeEach
    void resetModelCalls() {
        FakeModel.resetStats();
    }

    @Test
    @DisplayName("冷流被订阅两次，模型就被调用两次")
    void coldFluxRunsOncePerSubscribe() {
        Flux<BotEvent> reply = FakeModel.reply("我的订单到哪了？");
        assertThat(FakeModel.calls()).isZero();

        for (int i = 0; i < 2; i++) {
            StepVerifier.withVirtualTime(() -> reply)
                    .thenAwait(Duration.ofSeconds(5))
                    .thenConsumeWhile(event -> true)
                    .verifyComplete();
        }

        assertThat(FakeModel.calls()).isEqualTo(2);
    }

    @Test
    @DisplayName("热流在没有订阅者时推进去的元素会丢，并返回 FAIL_ZERO_SUBSCRIBER")
    void hotSinkDropsEventsWithoutSubscriber() {
        Sinks.Many<String> board = Sinks.many().multicast().directBestEffort();

        assertThat(board.tryEmitNext("9 号用户提问"))
                .isEqualTo(Sinks.EmitResult.FAIL_ZERO_SUBSCRIBER);

        StepVerifier.create(board.asFlux())
                .then(
                        () ->
                                assertThat(board.tryEmitNext("10 号用户提问"))
                                        .isEqualTo(Sinks.EmitResult.OK))
                .expectNext("10 号用户提问")
                .thenCancel()
                .verify();
    }

    @Test
    @DisplayName("replay().limit(2) 让晚来的订阅者补看最近两条")
    void replayDeliversBufferedElements() {
        Sinks.Many<String> history = Sinks.many().replay().limit(2);
        history.tryEmitNext("第一条");
        history.tryEmitNext("第二条");
        history.tryEmitNext("第三条");

        StepVerifier.create(history.asFlux()).expectNext("第二条", "第三条").thenCancel().verify();
    }

    @Test
    @DisplayName("事件自己带着线程名，能看出是谁发出的")
    void eventCarriesThreadName() {
        BotEvent event = BotEvent.of(EventType.TEXT, "你好");
        assertThat(event.thread()).isEqualTo(Thread.currentThread().getName());
    }
}
