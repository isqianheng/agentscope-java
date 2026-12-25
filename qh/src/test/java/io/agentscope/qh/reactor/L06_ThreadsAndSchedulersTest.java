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

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;

/** 线程行为测试：用线程名断言"谁换了线程、谁没换"。JUnit 里主线程也叫 main，正好拿来对比。 */
class L06_ThreadsAndSchedulersTest {

    /** {@code publishOn} 只抬下游：上游还在 main，下游已经换了线程。 */
    @Test
    @DisplayName("publishOn：上游不动，下游换线程")
    void publishOnMovesDownstreamOnly() {
        List<String> threads = new CopyOnWriteArrayList<>();
        Flux.just(1)
                .doOnNext(value -> threads.add("upstream:" + Thread.currentThread().getName()))
                .publishOn(Schedulers.single())
                .doOnNext(value -> threads.add("downstream:" + Thread.currentThread().getName()))
                .blockLast();
        assertThat(threads).hasSize(2);
        assertThat(threads.get(0)).isEqualTo("upstream:main");
        assertThat(threads.get(1)).startsWith("downstream:").isNotEqualTo("downstream:main");
    }

    /** {@code subscribeOn} 抬整条上游：连 doOnSubscribe 都不在 main 上了。 */
    @Test
    @DisplayName("subscribeOn：订阅动作和上游一起换线程")
    void subscribeOnMovesSubscriptionAndUpstream() {
        List<String> threads = new CopyOnWriteArrayList<>();
        Flux.just(1)
                .doOnSubscribe(
                        subscription -> threads.add("subscribe:" + Thread.currentThread().getName()))
                .doOnNext(value -> threads.add("next:" + Thread.currentThread().getName()))
                .subscribeOn(Schedulers.boundedElastic())
                .blockLast();
        assertThat(threads).hasSize(2);
        assertThat(threads.get(0)).startsWith("subscribe:").isNotEqualTo("subscribe:main");
        assertThat(threads.get(1)).startsWith("next:").isNotEqualTo("next:main");
    }
}
