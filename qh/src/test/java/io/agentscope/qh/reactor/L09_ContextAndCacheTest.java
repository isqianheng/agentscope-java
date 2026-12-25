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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import reactor.util.context.Context;

/** Context 与缓存测试：Context 能读到、cache 只执行一次、transform 生效。 */
class L09_ContextAndCacheTest {

    /** {@code contextWrite} 的值必须能被上游的 {@code deferContextual} 读到。 */
    @Test
    @DisplayName("Context：写在链尾，上游读得到")
    void contextIsVisibleUpstream() {
        Mono<String> mono =
                Mono.deferContextual(
                                context ->
                                        Mono.just(
                                                context.getOrDefault(
                                                        L09_ContextAndCache.TRACE_KEY, "无")))
                        .contextWrite(Context.of(L09_ContextAndCache.TRACE_KEY, "trace-1"));
        StepVerifier.create(mono).expectNext("trace-1").verifyComplete();
    }

    /** 没写 Context 时读到的是默认值，而不是抛异常。 */
    @Test
    @DisplayName("Context：没有值时返回默认值")
    void contextFallsBackToDefault() {
        Mono<String> mono =
                Mono.deferContextual(
                        context ->
                                Mono.just(
                                        context.getOrDefault(
                                                L09_ContextAndCache.TRACE_KEY, "无")));
        StepVerifier.create(mono).expectNext("无").verifyComplete();
    }

    /** {@code cache()} 把第一次的结果存下来，第二次订阅不再执行。 */
    @Test
    @DisplayName("cache：两次订阅只执行一次")
    void cacheRunsOnlyOnce() {
        AtomicInteger calls = new AtomicInteger();
        Mono<String> cached =
                Mono.fromCallable(
                                () -> {
                                    calls.incrementAndGet();
                                    return "查询结果";
                                })
                        .cache();
        assertThat(cached.block()).isEqualTo("查询结果");
        assertThat(cached.block()).isEqualTo("查询结果");
        assertThat(calls).hasValue(1);
    }

    /** 对照组：不加 cache，每次订阅都真的执行。 */
    @Test
    @DisplayName("无 cache：每次订阅都执行")
    void withoutCacheRunsPerSubscriber() {
        AtomicInteger calls = new AtomicInteger();
        Mono<String> query =
                Mono.fromCallable(
                        () -> {
                            calls.incrementAndGet();
                            return "查询结果";
                        });
        query.block();
        query.block();
        assertThat(calls).hasValue(2);
    }

    /** {@code transform} 就是把一个操作符函数套在整条流上。 */
    @Test
    @DisplayName("transform：函数作用于整条流")
    void transformAppliesFunction() {
        List<Integer> seen = new ArrayList<>();
        Flux.range(1, 3).transform(flux -> flux.map(value -> value * 10)).subscribe(seen::add);
        assertThat(seen).containsExactly(10, 20, 30);
    }
}
