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
 * 假订单服务：模拟一次 300ms 的数据库查询，返回 {@link Mono}。
 *
 * <p>为什么"查数据库"要返回 {@code Mono} 而不是直接返回对象？因为它天然是"零个或一个结果 + 可能失败 + 需要等待"的东西，正好是 {@link Mono} 的语义。
 *
 * <p>注意 {@link #find} 里也用了 {@link Mono#defer} + {@link Mono#delay}：查询的耗时发生在"订阅时"而不是"调用时"，这样它才能和别的流正确拼接、被虚拟时间快进、被取消。
 */
public final class OrderService {

    /** 查询耗时，模拟一次数据库往返。 */
    public static final Duration QUERY_DELAY = Duration.ofMillis(300);

    /** 假数据库：只有这两个订单查得到，别的订单号会返回空。 */
    private static final Map<String, Order> KNOWN =
            Map.of(
                    "A12345", new Order("A12345", "无线耳机", "已发货"),
                    "A10001", new Order("A10001", "机械键盘", "配送中"));

    private OrderService() {}

    /** 按订单号查订单：查不到时发一个"空"信号（onComplete 但没有 onNext），不会报错。 */
    public static Mono<Order> find(String orderId) {
        return Mono.defer(() -> Mono.delay(QUERY_DELAY).then(Mono.justOrEmpty(KNOWN.get(orderId))));
    }

    /** 一个订单的全部信息。 */
    public record Order(String id, String item, String status) {

        /** 给模型看的一行摘要。 */
        public String summary() {
            return "订单 " + id + "：「" + item + "」当前状态：" + status;
        }
    }
}
