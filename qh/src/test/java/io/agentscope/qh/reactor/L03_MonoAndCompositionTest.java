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

import io.agentscope.qh.reactor.support.LogisticsService;
import io.agentscope.qh.reactor.support.OrderService;
import java.time.Duration;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import reactor.util.function.Tuple2;

/** 第 3 课的行为断言：zip 并行、flatMap 串行、空结果兜底、Mono 与 Flux 互转。 */
class L03_MonoAndCompositionTest {

    @Test
    @DisplayName("zip 是并行的：300ms 和 500ms 同时在跑，520ms 内就齐了")
    void zipRunsInParallel() {
        Mono<Tuple2<OrderService.Order, LogisticsService.Logistics>> both =
                Mono.zip(OrderService.find("A12345"), LogisticsService.query("A12345"));

        StepVerifier.withVirtualTime(() -> both)
                .thenAwait(Duration.ofMillis(520))
                .expectNextMatches(
                        pair ->
                                pair.getT1().id().equals("A12345")
                                        && pair.getT2().orderId().equals("A12345"))
                .verifyComplete();
    }

    @Test
    @DisplayName("flatMap 是串行的：300ms 之后才开始 500ms，850ms 才拿到结果")
    void flatMapRunsSerially() {
        Mono<LogisticsService.Logistics> serial =
                OrderService.find("A12345").flatMap(order -> LogisticsService.query(order.id()));

        StepVerifier.withVirtualTime(() -> serial)
                .thenAwait(Duration.ofMillis(850))
                .expectNextMatches(logistics -> logistics.orderId().equals("A12345"))
                .verifyComplete();
    }

    @Test
    @DisplayName("查不到的订单走 switchIfEmpty 兜底")
    void emptyResultFallsBack() {
        Mono<String> answer =
                OrderService.find("B00000")
                        .map(OrderService.Order::summary)
                        .switchIfEmpty(Mono.just("请提供订单号"));

        StepVerifier.create(answer).expectNext("请提供订单号").verifyComplete();
    }

    @Test
    @DisplayName("thenMany 丢掉前面的元素，concatWith 保留")
    void thenManyDropsPreviousValues() {
        StepVerifier.create(Flux.just(1, 2, 3).thenMany(Flux.just(9)))
                .expectNext(9)
                .verifyComplete();

        StepVerifier.create(Flux.just(1, 2, 3).concatWith(Flux.just(9)))
                .expectNext(1, 2, 3, 9)
                .verifyComplete();
    }

    @Test
    @DisplayName("Mono<Void> 只有完成信号，没有值")
    void monoVoidCompletesWithoutValue() {
        Mono<Void> saved = Mono.delay(Duration.ofMillis(50)).then();

        StepVerifier.withVirtualTime(() -> saved)
                .thenAwait(Duration.ofMillis(60))
                .verifyComplete();
    }
}
