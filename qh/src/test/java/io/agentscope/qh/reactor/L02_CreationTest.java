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

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.test.StepVerifier;

/** 第 2 课的行为断言：defer 延迟执行、create 能收尾、generate 是同步的、unicast 只服务一个订阅者。 */
class L02_CreationTest {

    @Test
    @DisplayName("defer 在每次订阅时才执行，just 在装配时就执行")
    void deferRunsPerSubscription() {
        AtomicInteger counter = new AtomicInteger();

        Mono<Integer> eager = Mono.just(counter.incrementAndGet());
        assertThat(counter).hasValue(1);

        Mono<Integer> lazy = Mono.defer(() -> Mono.just(counter.incrementAndGet()));
        assertThat(counter).hasValue(1);

        StepVerifier.create(lazy).expectNext(2).verifyComplete();
        StepVerifier.create(lazy).expectNext(3).verifyComplete();

        StepVerifier.create(eager).expectNext(1).verifyComplete();
        StepVerifier.create(eager).expectNext(1).verifyComplete();
    }

    @Test
    @DisplayName("create 的 onCancel 钩子在订阅者取消时被调用")
    void createRunsCancelHook() {
        AtomicBoolean cancelled = new AtomicBoolean();
        Flux<String> flux = Flux.create(sink -> sink.onCancel(() -> cancelled.set(true)));

        StepVerifier.create(flux).thenCancel().verify();

        assertThat(cancelled).isTrue();
    }

    @Test
    @DisplayName("generate 是同步的：订阅时一口气发完，没有时间间隔")
    void generateEmitsSynchronously() {
        Flux<String> tokens =
                Flux.generate(
                        () -> 0,
                        (index, sink) -> {
                            if (index == 3) {
                                sink.complete();
                                return index;
                            }
                            sink.next("块" + index);
                            return index + 1;
                        });

        StepVerifier.create(tokens).expectNext("块0", "块1", "块2").verifyComplete();
    }

    @Test
    @DisplayName("interval 搭配 take 会在第 3 个之后完成")
    void intervalWithTakeCompletes() {
        StepVerifier.withVirtualTime(() -> Flux.interval(Duration.ofMillis(300)).take(3))
                .thenAwait(Duration.ofSeconds(1))
                .expectNext(0L, 1L, 2L)
                .verifyComplete();
    }

    @Test
    @DisplayName("unicast 会替唯一订阅者排队，并拒绝第二个订阅者")
    void unicastBuffersForSingleSubscriber() {
        Sinks.Many<String> mailbox = Sinks.many().unicast().onBackpressureBuffer();
        mailbox.tryEmitNext("离线消息 1");
        mailbox.tryEmitNext("离线消息 2");

        List<String> received = new ArrayList<>();
        mailbox.asFlux().subscribe(received::add);
        assertThat(received).containsExactly("离线消息 1", "离线消息 2");

        StepVerifier.create(mailbox.asFlux())
                .expectErrorMatches(
                        error ->
                                error instanceof IllegalStateException
                                        && error.getMessage().contains("single Subscriber"))
                .verify();
    }
}
