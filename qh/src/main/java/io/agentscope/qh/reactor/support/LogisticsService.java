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
package io.agentscope.qh.reactor.support;

import java.time.Duration;
import java.util.Map;
import reactor.core.publisher.Mono;

/**
 * 假物流服务：模拟一次 500ms 的查询，故意比 {@link OrderService} 慢。
 *
 * <p>两个服务一个 300ms、一个 500ms，是为了在第三课直观地量出 {@link Mono#zip} 的并行（约 500ms）和 {@code flatMap} 的串行（约 800ms）。
 */
public final class LogisticsService {

    /** 查询耗时，故意比订单查询慢 200ms。 */
    public static final Duration QUERY_DELAY = Duration.ofMillis(500);

    /** 假物流库：和订单号一一对应。 */
    private static final Map<String, Logistics> KNOWN =
            Map.of(
                    "A12345", new Logistics("A12345", "上海转运中心", "明天 18:00 前"),
                    "A10001", new Logistics("A10001", "杭州分拨中心", "后天 12:00 前"));

    private LogisticsService() {}

    /** 按订单号查物流：查不到时同样是"空"。 */
    public static Mono<Logistics> query(String orderId) {
        return Mono.defer(() -> Mono.delay(QUERY_DELAY).then(Mono.justOrEmpty(KNOWN.get(orderId))));
    }

    /** 一个订单的物流信息。 */
    public record Logistics(String orderId, String location, String eta) {

        /** 给模型看的一行摘要。 */
        public String summary() {
            return "物流 " + orderId + "：当前在" + location + "，预计" + eta + "送达";
        }
    }
}
