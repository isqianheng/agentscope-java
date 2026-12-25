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

import java.time.Duration;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

/** 用虚拟时间验证四个合并运算符的"顺序"差异：真实的 150ms 延迟在这里被压缩成 0 成本。 */
class L04_ConcurrencyTest {

    /**
     * {@code concatMap} 等前一条结束才订阅下一条，所以元素按上游顺序出去。
     *
     * <p>{@code withVirtualTime} 让 {@code Mono.delay} 挂在 {@code Schedulers.parallel()}
     * 的虚拟时钟上，断言里的 {@code thenAwait} 直接把手表拨快。
     */
    @Test
    @DisplayName("concatMap：顺序严格")
    void concatMapKeepsOrder() {
        Flux<Integer> serial =
                Flux.just(1, 2, 3).concatMap(i -> Mono.delay(Duration.ofMillis(100)).thenReturn(i));
        StepVerifier.withVirtualTime(() -> serial)
                .thenAwait(Duration.ofMillis(400))
                .expectNext(1, 2, 3)
                .verifyComplete();
    }

    /**
     * {@code flatMap} 三条流同时订阅，谁先完成谁先出。
     *
     * <p>这里故意让 3 最快（100ms）、1 最慢（300ms），于是输出顺序是 3、2、1。
     */
    @Test
    @DisplayName("flatMap：按完成先后交错")
    void flatMapEmitsInCompletionOrder() {
        Flux<Integer> parallel =
                Flux.just(1, 2, 3)
                        .flatMap(i -> Mono.delay(Duration.ofMillis(400 - i * 100)).thenReturn(i));
        StepVerifier.withVirtualTime(() -> parallel)
                .thenAwait(Duration.ofMillis(500))
                .expectNext(3, 2, 1)
                .verifyComplete();
    }

    /** {@code switchMap} 只留最新的一条，前面的流还没出结果就被取消，所以只能看到 3。 */
    @Test
    @DisplayName("switchMap：只保留最后一个")
    void switchMapKeepsOnlyLatest() {
        Flux<Integer> latest =
                Flux.just(1, 2, 3).switchMap(i -> Mono.delay(Duration.ofMillis(300)).thenReturn(i));
        StepVerifier.withVirtualTime(() -> latest)
                .thenAwait(Duration.ofMillis(400))
                .expectNext(3)
                .verifyComplete();
    }
}
