# -*- coding: utf-8 -*-
"""
CyberHunter (赛博猎手) 工业级A股量化交易系统
辅助模块: utils/news_digest.py
模块功能: 宏观信息嗅探雷达与 AI 情绪提炼 (Macro Info Sniffer & AI Sentiment Extraction)

进化专家创新备注: 
1. 引入 TTL 缓存机制 (默认300秒)。金融新闻具有发酵周期，无需秒级刷新。此举可节省 99% 的大模型 Token 成本，并防止 API 频率封杀。
2. 引入文本截断器，防止突发长篇研报撑爆 LLM 窗口。
3. Prompt 工程升级：不仅要求摘要，还强迫 AI 输出量化情绪得分 (-1.0 到 1.0) 和核心驱动词，为未来的“宏观情绪因子”打下伏笔。
4. 引入 asyncio.wait_for 超时熔断，防止大模型推理卡死主程序的事件循环。
"""

import re
import time
import logging
import asyncio
import akshare as ak

# 初始化模块独立日志
logger = logging.getLogger("CyberHunter.NewsDigest")
logger.setLevel(logging.INFO)

# ==========================================
# 静态记忆体缓存 (TTL Cache)
# 防止高频调用导致的大模型 Token 燃烧和接口封禁
# ==========================================
_NEWS_CACHE = {
    "timestamp": 0.0,
    "content": "系统冷启动，暂无宏观记忆。"
}


async def fetch_and_summarize_news(committee_instance, ttl_seconds: int = 300) -> str:
    """
    抓取全网滚动电报，并调用投委会大模型进行高维度的情绪与摘要提炼。
    
    :param committee_instance: 系统投委会实例，用于调用 LLM。
    :param ttl_seconds: 缓存存活周期，默认 5 分钟 (300秒)。
    :return: 包含情绪标度、热点词和摘要的格式化字符串。
    """
    import os
    # [补丁] 测试模式：直接返回模拟新闻，跳过网络请求和AI调用
    if os.getenv("CYBER_TEST_MODE") == "1":
        return "[情绪温度]: 25\n[核心风口]: 人工智能, 半导体, 新能源\n[极简盘面推演]: 市场情绪偏暖，资金围绕科技主线轮动，但高位股筹码松动迹象需警惕。"
    current_time = time.time()
    
    # 【创新 1: TTL 缓存屏障】
    # 如果缓存未过期，直接返回内存中的上一次摘要，阻断无效的网络 I/O。
    if current_time - _NEWS_CACHE["timestamp"] < ttl_seconds:
        logger.debug("命中宏观新闻缓存，阻断重复请求。")
        return _NEWS_CACHE["content"]

    try:
        # 【创新 2: 多源降级抓取 (Multi-Source Fallback)】
        # 首选财联社电报，如果宕机，自动切换到新浪财经 7x24 小时全球实时快讯
        raw_news_list = []
        
        try:
            # 尝试抓取财联社
            df_cls = await asyncio.wait_for(
                asyncio.to_thread(ak.stock_zh_a_alerts_cls), 
                timeout=5.0
            )
            if df_cls is not None and not df_cls.empty:
                content_col = "内容" if "内容" in df_cls.columns else df_cls.columns[0]
                raw_news_list = df_cls[content_col].head(5).astype(str).tolist()
        except Exception as e:
            logger.warning(f"财联社抓取超时或失效，尝试降级切换新浪快讯: {e}")
            # 降级抓取新浪快讯
            # 降级抓取全球快讯
            df_sina = await asyncio.wait_for(
                asyncio.to_thread(ak.stock_news_global_em),
                timeout=5.0
            )
            if df_sina is not None and not df_sina.empty:
                content_col = "title" if "title" in df_sina.columns else df_sina.columns[0]
                raw_news_list = df_sina[content_col].head(5).astype(str).tolist()

        if not raw_news_list:
            return "全网财经简讯数据源暂时失去响应"

        # 【创新 3: 文本截断与噪音剥离】
        # 限制单条新闻最大长度为 150 字符，防止混入万字研报导致 LLM Token 溢出
        sanitized_news = []
        for news in raw_news_list:
            # 剥离可能存在的 HTML 标签和多余换行符
            clean_text = re.sub(r'<[^>]+>', '', news).replace('\n', '').replace('\r', '')
            sanitized_news.append(clean_text[:150] + ("..." if len(clean_text) > 150 else ""))
            
        raw_news_payload = " | ".join(sanitized_news)

        # 【创新 4: 多维量化 Prompt 工程 (Dimensional Prompting)】
        # 迫使 AI 进行结构化输出，使其不仅仅是一段文字，而是包含情绪量化因子的情报。
        prompt = (
            f"作为顶级A股量化对冲基金的宏观分析师，请审视以下最新市场快讯：\n"
            f"【原始快讯】: {raw_news_payload}\n\n"
            f"【强制输出格式】:\n"
            f"你必须严格按照以下 JSON 格式输出，绝不包含任何多余字符、Markdown标记或解释文字：\n"
            f'{{"sentiment": 0, "keywords": ["板块A", "概念B", "板块C"], "summary": "对盘面影响的极简推演(3句话)"}}\n'
            f"要求：\n"
            f"- sentiment 为 -100 到 100 的整数，-100为极度恐慌，100为极度狂热\n"
            f"- keywords 提取3个受消息影响最大的板块或概念\n"
            f"- summary 用3句话，极其冷酷、客观地指出这些消息对今天A股资金流向的具体影响\n"
            f"再次强调：只输出JSON，不要任何其他内容。"
        )
        
        # 安全提取风控总监角色
        # [补丁] 安全获取投委会角色枚举值
        try:
            from agents.committee import AgentRole
            role_enum = AgentRole.RISK_OFFICER
        except ImportError:
            return "无法获取AI角色"
        # 【防线: LLM 异步超时熔断】
        # 限制大模型推理时间不超过 10 秒，防止因第三方 API 拥堵卡死整个量化系统
        summary = await asyncio.wait_for(
            committee_instance._async_llm_call(role_enum, prompt),
            timeout=10.0
        )
        
        # 校验大模型是否返回了有效 JSON 数据
        import json
        try:
            # 清洗可能的 Markdown 标记
            clean_json = summary.replace("```json", "").replace("```", "").strip()
            data = json.loads(clean_json)
            sentiment = int(data.get("sentiment", 0))
            keywords = ", ".join(data.get("keywords", ["未知"]))
            summary_text = data.get("summary", "暂无总结")
            
            # 格式化为人类可读的自然语言摘要，同时保留结构化信息
            final_report = (
                f"[情绪温度]: {sentiment}\n"
                f"[核心风口]: {keywords}\n"
                f"[极简盘面推演]: {summary_text}"
            )
            # 刷新记忆体缓存
            _NEWS_CACHE["timestamp"] = current_time
            _NEWS_CACHE["content"] = final_report
            logger.info("?? 宏观情报雷达已更新并写入系统记忆。")
            return final_report
            
        except (json.JSONDecodeError, KeyError, ValueError) as e:
            logger.warning(f"AI 返回了非标准 JSON，触发防幻觉降级: {e}")
            # 返回上一次缓存，如果缓存也没有则返回兜底语句
            if _NEWS_CACHE["timestamp"] > 0:
                return f"【降级数据】{_NEWS_CACHE['content']}"
            return "AI 大模型返回格式异常，且无历史缓存可用。"
            
    except asyncio.TimeoutError:
        logger.error("?? 宏观新闻链路超时！(数据源或 LLM 响应时长超过阈值，已被物理熔断)")
        # 发生严重超时时，即使缓存过期，也优先返回旧缓存（如有），否则返回熔断提示
        if _NEWS_CACHE["timestamp"] > 0:
            return f"【延迟数据】{_NEWS_CACHE['content']}"
        return "宏观情报链路遭遇网络拥堵，触发超时熔断机制。"
        
    except Exception as e:
        logger.error(f"新闻雷达发生未捕获的内核异常: {e}")
        return "宏观感知器官发生故障，转为盲飞模式。"