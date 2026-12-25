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

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;
import reactor.test.StepVerifier;

/** 取消行为测试：取消之后"不再有新事件""清理照样执行"这两件事都要能被断言。 */
class L08_CancellationTest {

    /**
     * {@code dispose()} 之后，定时器不再产生事件。
     *
     * <p>这里不用虚拟时间：要验证的正是"真实的定时器被拆掉了"，虚拟时间会绕过它。
     */
    @Test
    @DisplayName("dispose：上游定时器停止，不再有新事件")
    void disposeStopsUpstreamTimer() throws InterruptedException {
        List<Long> ticks = new CopyOnWriteArrayList<>();
        Disposable subscription = Flux.interval(Duration.ofMillis(100)).subscribe(ticks::add);
        Thread.sleep(350);
        subscription.dispose();
        int seenBeforeDispose = ticks.size();
        Thread.sleep(300);
        assertThat(ticks).hasSize(seenBeforeDispose);
    }

    /** {@code doFinally} 收到的信号是 CANCEL，而不是 COMPLETE。 */
    @Test
    @DisplayName("doFinally：被取消时信号为 CANCEL")
    void doFinallyReportsCancelSignal() {
        AtomicReference<SignalType> signal = new AtomicReference<>();
        Disposable subscription = Flux.<String>never().doFinally(signal::set).subscribe();
        subscription.dispose();
        assertThat(signal.get()).isEqualTo(SignalType.CANCEL);
    }

    /** {@code using} 的清理函数在取消路径上也会执行。 */
    @Test
    @DisplayName("using：取消时照样关闭资源")
    void usingClosesResourceOnCancel() {
        AtomicBoolean closed = new AtomicBoolean();
        Disposable subscription =
                Mono.using(
                                () -> "session",
                                session -> Mono.<String>never(),
                                session -> closed.set(true))
                        .subscribe();
        subscription.dispose();
        assertThat(closed).isTrue();
    }

    /** {@code takeUntilOther} 在另一条流发出元素时立刻结束，模型那边还一个字都没发。 */
    @Test
    @DisplayName("takeUntilOther：另一条流先到就提前完成")
    void takeUntilOtherCompletesEarly() {
        StepVerifier.withVirtualTime(
                        () -> FakeModelSlowStub.slow().takeUntilOther(Mono.delay(Duration.ofSeconds(1))))
                .thenAwait(Duration.ofSeconds(3))
                .verifyComplete();
    }

    /** 用一个只 delay 不产值的桩代替 {@code FakeModel.slow}，让测试专注在取消时机上。 */
    private static final class FakeModelSlowStub {

        static Flux<String> slow() {
            return Mono.delay(Duration.ofSeconds(2)).thenMany(Flux.just("迟到的回答"));
        }
    }
}
