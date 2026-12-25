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
package io.agentscope.qh;

import io.agentscope.core.ReActAgent;
import io.agentscope.core.event.AgentEvent;
import io.agentscope.core.event.TextBlockDeltaEvent;
import io.agentscope.core.event.TextBlockStartEvent;
import io.agentscope.core.event.ThinkingBlockDeltaEvent;
import io.agentscope.core.event.ThinkingBlockStartEvent;
import io.agentscope.core.event.ToolCallStartEvent;
import io.agentscope.core.event.ToolResultEndEvent;
import io.agentscope.core.message.Msg;
import io.agentscope.core.message.TextBlock;
import io.agentscope.core.message.UserMessage;
import io.agentscope.core.state.AgentState;
import io.agentscope.core.tool.Tool;
import io.agentscope.core.tool.ToolParam;
import io.agentscope.core.tool.Toolkit;
import io.agentscope.extensions.model.ollama.OllamaChatModel;
import io.agentscope.extensions.model.ollama.options.OllamaOptions;

/**
 * ReActAgent 学习 Demo：在 main 里直接执行，不启动服务。
 *
 * <h2>运行前置</h2>
 *
 * <p>{@code ollama serve} 已启动，且已 {@code ollama pull qwen3.5:4b}。
 * 连接地址可用环境变量 {@code OLLAMA_BASE_URL} 覆盖，模型名可用 {@code -Dollama.model=xxx} 覆盖。
 *
 * <h2>ReAct 机制：Reasoning + Acting</h2>
 *
 * <p>ReAct = Reasoning + Acting。LLM 本身只会"生成文本"，ReAct 让它循环做两件事，直到给出最终答案：
 *
 * <p>1. Reasoning（推理）：把"系统提示 + 历史消息 + 工具清单"发给模型，模型要么直接输出文本答案（循环结束），要么输出 tool_call（"我想调用某工具、参数是什么"）。
 * 对应 {@link ReActAgent#reasoning}，由 {@link ReActAgent#runLoop} 驱动循环。
 *
 * <p>2. Acting（行动）：框架（不是模型！）在本地真正执行这些工具，把结果作为 tool 消息追加进上下文，然后回到第 1 步。对应 {@link ReActAgent#acting}。
 *
 * <p>循环一直转，直到 {@link ReActAgent#isFinished} 判定结束（模型不再发起 tool_call、输出了纯文本答案），或达到 maxIters 上限（超限后框架强制模型做一次"总结"收尾）。
 *
 * <h2>本 demo 会发生什么</h2>
 *
 * <p>第 1 轮 Reasoning 模型请求调用 {@code get_current_time}；框架执行工具、结果写回上下文；第 2 轮 Reasoning 模型看到结果，输出文本答案，循环结束。
 *
 * <h2>其它机制速查</h2>
 *
 * <p>本 demo 未全部触发，点击跳转阅读源码：
 *
 * <ul>
 *   <li>记忆：每轮 user / assistant / tool 消息都追加进 {@link AgentState}，下一轮 Reasoning 全量带给模型
 *   <li>流式事件：模型的每个 chunk 拆成 {@link AgentEvent}，如思考 {@link ThinkingBlockDeltaEvent}、正文 {@link TextBlockDeltaEvent}、工具调用 {@link ToolCallStartEvent}、工具结果 {@link ToolResultEndEvent}
 *   <li>工具清单如何发给模型：{@link Toolkit} 与 {@link Tool}
 *   <li>进阶机制：结构化输出、权限人工确认、{@code MiddlewareBase} 中间件、{@code AgentStateStore} 状态持久化、{@link ReActAgent#interrupt()} 中断
 * </ul>
 */
public class ReActAgentDemo {

    /**
     * Ollama 服务地址；{@link OllamaChatModel} 的默认值就是 localhost:11434。
     */
    private static final String DEFAULT_BASE_URL = "http://localhost:11434";

    /**
     * 本地模型名 —— 必须与 {@code ollama list} 里的名字一致。
     */
    private static final String DEFAULT_MODEL = "qwen3.5:4b";

    /**
     * Demo 入口：构造模型 → 注册工具 → 组装 agent → 发起一次调用，观察完整 ReAct 循环。
     *
     * <p>故意问一个模型无法自知的问题（现在几点 + 计算器算式），迫使它走 tool_call 路径。{@link ReActAgent#streamEvents} 流式吐出过程事件；{@link ReActAgent#call} 阻塞拿最终 {@link Msg}（这里两个都用，方便对照观察）。
     */
    public static void main(String[] args) throws Exception {
        String baseUrl = firstNonBlank(System.getenv("OLLAMA_BASE_URL"), DEFAULT_BASE_URL);
        String modelName = firstNonBlank(System.getProperty("ollama.model"), DEFAULT_MODEL);

        System.out.println("=".repeat(70));
        System.out.println("ReActAgent 学习 Demo  (Ollama: " + baseUrl + "  model: " + modelName + ")");
        System.out.println("=".repeat(70));

        OllamaChatModel model = createOllamaModel(baseUrl, modelName);
        ReActAgent agent = createAgent(model, createToolkit());

        String question = "现在几点了？顺便用计算器算一下 123 * 456 等于多少。";
        System.out.println("\n>>> 用户: " + question + "\n");
        System.out.println("--- ReAct 循环事件流 ---\n");

        Msg userMsg = new UserMessage(question);

        /** streamEvents：订阅循环过程中的每一条 {@link AgentEvent}，直到循环结束。唯一参数是本轮的用户消息 {@link UserMessage}。 */
        agent.streamEvents(userMsg).doOnNext(ReActAgentDemo::printEvent).blockLast();

        System.out.println("\n--- 循环结束 ---");

        /** call：阻塞等循环结束，返回最终 {@link Msg}。上下文已积累在 {@link AgentState} 里，模型能看到前一轮的工具结果。 */
        Msg finalMsg = agent.call(userMsg).block();
        System.out.println("最终文本答案:\n" + extractText(finalMsg));

        /** {@link AgentState#getContext} 是会话记忆：user / assistant(tool_call) / tool(结果) / assistant(答案) 这几条消息，就是下一轮 Reasoning 发给模型的全部输入。 */
        System.out.println("\nAgentState 中的消息轨迹:\n" + agent.getAgentState().getContext());
    }

    /**
     * 构造连接本地 Ollama 的模型。
     *
     * <p>{@link OllamaChatModel} 实现 core 的模型接口，把 {@link Msg} 列表转成 Ollama 的 HTTP 请求（{@code /api/chat}）并流式返回 chunk。ReActAgent 只面向模型接口编程，换任何 provider（dashscope / openai / ...）都不用改 agent 代码。
     *
     * <p>也可以走注册表方式：{@code ReActAgent.builder().model("ollama:qwen3.5:4b")}，由 ServiceLoader 注册的 {@code OllamaModelProvider} 自动创建（baseUrl 读 {@code OLLAMA_BASE_URL} 环境变量）。
     *
     * <p>numCtx 注意调大：Ollama 默认上下文窗口很小，"系统提示 + 历史 + 工具清单 JSON"很容易被截断，导致模型根本"看不到"工具。见 {@link OllamaOptions.Builder#numCtx}。
     */
    private static OllamaChatModel createOllamaModel(String baseUrl, String modelName) {
        return OllamaChatModel.builder()
                .modelName(modelName)
                .baseUrl(baseUrl)
                .defaultOptions(OllamaOptions.builder().numCtx(8192).build())
                .build();
    }

    /**
     * 注册演示工具。
     *
     * <p>{@link Toolkit} 持有"工具名 → 实现"的映射：Reasoning 时框架把每个工具的 (name, description, JSON Schema 参数) 发给模型，Acting 时按 name 反查并真正调用。这里用最简单的 {@link Tool} 注解 POJO 方式（需要权限检查/异步时改为继承 {@code ToolBase}）。
     */
    private static Toolkit createToolkit() {
        Toolkit toolkit = new Toolkit();
        toolkit.registerTool(new DemoTools());
        return toolkit;
    }

    /**
     * 组装 ReActAgent。
     *
     * <p>sysPrompt 系统提示引导模型"先判断是否需要工具"，见 {@link ReActAgent.Builder#sysPrompt}；qwen3 系列会输出 think 思考段，在事件流里表现为 {@link ThinkingBlockDeltaEvent}。
     *
     * <p>maxIters 是循环最大轮数（一轮 = Reasoning + Acting），防止无限 tool_call 打转，见 {@link ReActAgent.Builder#maxIters}。
     */
    private static ReActAgent createAgent(OllamaChatModel model, Toolkit toolkit) {
        return ReActAgent.builder()
                .name("study-agent")
                .sysPrompt("你是一个乐于助人的助手。回答事实性问题前，先判断是否需要调用提供的工具获取真实数据；需要时调用工具，不要凭空编造。")
                .model(model)
                .toolkit(toolkit)
                .maxIters(6)
                .build();
    }

    /**
     * 把 ReAct 循环"直播"出来：按 {@link AgentEvent} 类型打印各阶段。
     *
     * <p>对照观察点：
     *
     * <ul>
     *   <li>{@link ThinkingBlockStartEvent} / {@link ThinkingBlockDeltaEvent}：Reasoning 里的思考内容（qwen3 的 think 段）
     *   <li>{@link TextBlockStartEvent} / {@link TextBlockDeltaEvent}：Reasoning 里的正文；若是最终答案则循环即将结束
     *   <li>{@link ToolCallStartEvent}：Acting 入口，模型发起 tool_call
     *   <li>{@link ToolResultEndEvent}：工具结果写回上下文，之后回到 Reasoning
     * </ul>
     */
    private static void printEvent(AgentEvent event) {
        if (event instanceof ThinkingBlockStartEvent) {
            System.out.println("\n[Reasoning] 模型开始思考(thinking):");
        } else if (event instanceof ThinkingBlockDeltaEvent e) {
            /** 思考内容增量，见 {@link ThinkingBlockDeltaEvent#getDelta()}。 */
            System.out.print(e.getDelta());
        } else if (event instanceof TextBlockStartEvent) {
            System.out.println("\n[Reasoning] 模型开始输出正文:");
        } else if (event instanceof TextBlockDeltaEvent e) {
            /** 正文增量，见 {@link TextBlockDeltaEvent#getDelta()}。 */
            System.out.print(e.getDelta());
        } else if (event instanceof ToolCallStartEvent e) {
            System.out.println("\n[Acting] 模型请求调用工具 → " + e.getToolCallName() + " (id=" + e.getToolCallId() + ")");
        } else if (event instanceof ToolResultEndEvent e) {
            System.out.println("[Acting] 工具执行完毕 → " + e.getToolCallName() + "，结果已写回上下文");
        }
    }

    /**
     * 从最终 {@link Msg} 里取出纯文本部分。
     *
     * <p>{@link Msg} 可能同时含 thinking / tool_use / text 等多种 content block；{@link ReActAgent#isFinished} 用的正是"无 tool_use 且有非空 text"这条结束规则。
     */
    private static String extractText(Msg msg) {
        StringBuilder sb = new StringBuilder();
        for (TextBlock block : msg.getContentBlocks(TextBlock.class)) {
            sb.append(block.getText());
        }
        return sb.toString();
    }

    /**
     * 取第一个非空字符串（环境变量 → 默认值的兜底）。
     */
    private static String firstNonBlank(String a, String b) {
        return (a != null && !a.isBlank()) ? a : b;
    }

    /**
     * 演示用的两个工具。
     *
     * <p>{@link Toolkit#registerTool} 反射扫描方法，为每个 {@link Tool} 方法生成 (name, description, JSON Schema)，这就是 Reasoning 阶段发给模型的"工具清单"。工具名 / 参数名建议 snake_case，利于 LLM 兼容。
     */
    public static class DemoTools {

        /**
         * 获取当前时间 —— 模型无法自知，必须调用。
         *
         * <p>无参工具：Reasoning 时模型只输出工具名，不输出参数。
         */
        @Tool(name = "get_current_time", description = "获取当前的日期和时间，格式 yyyy-MM-dd HH:mm:ss")
        public String getCurrentTime() {
            return java.time.LocalDateTime.now().format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
        }

        /**
         * 计算器 —— 演示带参数的工具。
         *
         * <p>每个参数都必须标注 {@link ToolParam}（Java 运行时不保留参数名），LLM 传参按 {@link ToolParam#name()} 映射到方法参数。
         */
        @Tool(name = "calculator", description = "计算两个整数的四则运算结果")
        public String calculate(
                @ToolParam(name = "a", description = "第一个整数") int a,
                @ToolParam(name = "b", description = "第二个整数") int b,
                @ToolParam(name = "operator", description = "运算符: +, -, * 或 /") String operator) {
            return switch (operator) {
                case "+" -> String.valueOf((long) a + b);
                case "-" -> String.valueOf((long) a - b);
                case "*" -> String.valueOf((long) a * b);
                case "/" -> b == 0 ? "错误: 除数为 0" : String.valueOf((double) a / b);
                default -> "不支持的运算符: " + operator;
            };
        }
    }
}
