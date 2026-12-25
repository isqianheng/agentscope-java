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
import io.agentscope.qh.reactor.support.FakeModel;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

/** 容错运算符的行为测试：重点是"错误被谁接住、之后还发不发事件"。 */
class L05_ErrorsAndTimeoutTest {

    /** {@code failing} 先发 TURN_START 再报错，所以 {@code onErrorResume} 之后能看到"头 + 兜底事件"。 */
    @Test
    @DisplayName("onErrorResume：错误转成一条新流，序列变成 TURN_START → 兜底")
    void onErrorResumeSwitchesToFallback() {
        Flux<BotEvent> handled =
                FakeModel.failing("测试问题")
                        .onErrorResume(error -> Flux.just(BotEvent.of(EventType.SYSTEM, "兜底")));
        StepVerifier.create(handled)
                .expectNextMatches(event -> event.type() == EventType.TURN_START)
                .expectNextMatches(event -> event.type() == EventType.SYSTEM)
                .verifyComplete();
    }

    /** {@code retry(2)}：失败 2 次、第 3 次成功，正好用掉全部重试额度。 */
    @Test
    @DisplayName("retry：重试次数用满后交给成功的那次订阅")
    void retryReSubscribesUntilSuccess() {
        AtomicInteger attempts = new AtomicInteger();
        Flux<String> flaky =
                Flux.defer(
                        () ->
                                attempts.incrementAndGet() <= 2
                                        ? Flux.error(new IllegalStateException("第 " + attempts.get() + " 次失败"))
                                        : Flux.just("成功"));
        StepVerifier.create(flaky.retry(2)).expectNext("成功").verifyComplete();
        assertThat(attempts).hasValue(3);
    }

    /** {@code timeout} 在虚拟时间里触发；不兜底时观众看到的错误就是 {@code TimeoutException}。 */
    @Test
    @DisplayName("timeout：沉默超过阈值就报超时")
    void timeoutFiresWhenUpstreamIsSilent() {
        StepVerifier.withVirtualTime(() -> Flux.<String>never().timeout(Duration.ofSeconds(1)))
                .thenAwait(Duration.ofSeconds(2))
                .expectError(java.util.concurrent.TimeoutException.class)
                .verify();
    }

    /** {@code onErrorMap} 只换外壳，cause 保留原始异常，方便日志追根因。 */
    @Test
    @DisplayName("onErrorMap：换成业务异常但保留 cause")
    void onErrorMapKeepsCause() {
        Flux<String> mapped =
                Flux.<String>error(new IllegalStateException("模型服务 503"))
                        .onErrorMap(error -> new IllegalArgumentException("模型调用失败", error));
        StepVerifier.create(mapped)
                .expectErrorSatisfies(
                        error -> {
                            assertThat(error)
                                    .isInstanceOf(IllegalArgumentException.class)
                                    .hasMessage("模型调用失败");
                            assertThat(error.getCause()).hasMessage("模型服务 503");
                        })
                .verify();
    }
}
