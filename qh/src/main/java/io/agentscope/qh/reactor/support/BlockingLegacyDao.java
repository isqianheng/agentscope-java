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

package io.agentscope.qh.reactor.support;

/**
 * 一段"老代码"：同步阻塞的数据库访问，没有返回值也没有回调，只会把当前线程卡住。
 *
 * <p>照抄它的样子是为了讲 {@code subscribeOn(Schedulers.boundedElastic())}：Reactor 里混进
 * 这种阻塞方法时，必须把它挪到弹性线程池，否则会堵住事件循环线程。
 */
public final class BlockingLegacyDao {

    private BlockingLegacyDao() {}

    /** 同步查订单：睡 300ms 再返回一句话，并且把线程名打出来，方便看它在哪个线程上跑。 */
    public static String lookup(String orderId) {
        DemoLog.note("老 DAO 开始查询 " + orderId + "，线程 " + Thread.currentThread().getName());
        DemoLog.sleep(300);
        return "订单 " + orderId + "：无线耳机，已发货";
    }
}
