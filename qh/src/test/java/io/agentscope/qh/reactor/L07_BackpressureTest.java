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

import io.agentscope.qh.reactor.support.DemoLog;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscription;
import reactor.core.publisher.BaseSubscriber;
import reactor.core.publisher.Flux;
import reactor.core.publisher.FluxSink;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;

/**
 * 背压测试：用"初始只要 1 条"的订阅来观察策略差异。
 *
 * <p>关键在 {@code StepVerifier.create(source, 1)} 的第二个参数 —— 它替我们决定订阅时
 * {@code request} 多少条，模拟一个慢消费者。
 */
class L07_BackpressureTest {

    /**
     * DROP 策略：没人要就直接丢，慢消费者只能拿到一小部分。
     *
     * <p>生产者一口气发 50 条，消费者每 20ms 才要 1 条，丢弃是必然的；
     * 这里只断言"远少于 50"，不锁死具体条数，避免测试对调度时序过敏。
     */
    @Test
    @DisplayName("DROP：慢消费者只拿到一小部分")
    void dropStrategyKeepsOnlyRequestedValues() throws InterruptedException {
        Flux<Integer> source =
                Flux.<Integer>create(
                                sink -> {
                                    Thread producer =
                                            new Thread(
                                                    () -> {
                                                        for (int value = 1; value <= 50; value++) {
                                                            sink.next(value);
                                                        }
                                                        sink.complete();
                                                    },
                                                    "producer");
                                    producer.start();
                                },
                                FluxSink.OverflowStrategy.DROP)
                        .publishOn(Schedulers.single(), 4);
        List<Integer> received = new CopyOnWriteArrayList<>();
        CountDownLatch done = new CountDownLatch(1);
        source.doFinally(signal -> done.countDown())
                .subscribe(
                        new BaseSubscriber<Integer>() {
                            @Override
                            protected void hookOnSubscribe(Subscription subscription) {
                                request(1);
                            }

                            @Override
                            protected void hookOnNext(Integer value) {
                                received.add(value);
                                DemoLog.sleep(20);
                                request(1);
                            }
                        });
        assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(received.size()).isLessThan(50);
    }

    /** BUFFER 策略：同样只要 1 条，但 2~5 被排队，之后再要就还能拿到。 */
    @Test
    @DisplayName("BUFFER：先排队，后面要得到")
    void bufferStrategyKeepsEverything() {
        Flux<Integer> source =
                Flux.create(
                        sink -> {
                            for (int i = 1; i <= 5; i++) {
                                sink.next(i);
                            }
                            sink.complete();
                        },
                        FluxSink.OverflowStrategy.BUFFER);
        StepVerifier.create(source, 1).expectNext(1).thenRequest(4).expectNext(2, 3, 4, 5).verifyComplete();
    }

    /** {@code limitRate(5)}：下游要 20 条，上游每次最多被要 5 条。 */
    @Test
    @DisplayName("limitRate：上游每次被要的量不超过 5")
    void limitRateCapsEveryRequest() {
        List<Long> requests = new CopyOnWriteArrayList<>();
        Flux.range(1, 20)
                .doOnRequest(requests::add)
                .limitRate(5)
                .subscribe(
                        new BaseSubscriber<Integer>() {
                            @Override
                            protected void hookOnSubscribe(Subscription subscription) {
                                request(Long.MAX_VALUE);
                            }
                        });
        assertThat(requests).isNotEmpty().allMatch(request -> request <= 5);
        assertThat(requests.stream().mapToLong(Long::longValue).sum()).isGreaterThanOrEqualTo(20);
    }
}
