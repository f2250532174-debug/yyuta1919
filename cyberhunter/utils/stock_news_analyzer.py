# -*- coding: utf-8 -*-
"""
赛博猎手 个股核心概念与利好利空AI简报模块
功能: 抓取个股概念、近期新闻，调用大模型生成极简小结
"""
import asyncio
import logging
import akshare as ak
from typing import Optional
from agents.committee import AgentRole

logger = logging.getLogger("CyberHunter.StockNewsAnalyzer")

class StockNewsAnalyzer:
    """个股新闻与概念分析器"""

    def __init__(self):
        pass

    async def fetch_stock_concepts(self, code: str) -> str:
        """获取个股所属核心概念（降级轻量版）"""
        try:
            # [补丁] 直接返回占位信息，避免在免费源断连时发起大量无效网络请求
            return "概念数据需TickFlow或Tushare支持"
        except Exception as e:
            logger.warning(f"获取个股概念失败: {e}")
            return "获取失败"
#后续希望在 TickFlow 正常时恢复概念查询，可以在 generate_summary 中调用 TickFlow 的适配器方法。但目前，稳定性优先。
    async def fetch_stock_news(self, code: str) -> str:
        """获取个股近期新闻，稳健提取标题列"""
        try:
            df = await asyncio.to_thread(ak.stock_news_em, symbol=code)
            if df is not None and not df.empty:
                # 自动寻找包含“标题”的列，或使用第一列
                title_col = None
                for col in df.columns:
                    if "标题" in col or "title" in col.lower():
                        title_col = col
                        break
                if title_col is None:
                    title_col = df.columns[0]
                titles = df[title_col].head(5).tolist()
                return " | ".join(titles)
            return "无近期新闻"
        except Exception as e:
            logger.warning(f"获取个股新闻失败: {e}")
            return "获取失败"
    async def generate_summary(self, code: str, name: str, concepts: str, news: str, committee_instance) -> str:
        """调用大模型生成极简小结"""
        if committee_instance is None or not hasattr(committee_instance, 'client') or not committee_instance.client:
            return f"核心概念: {concepts}\n近期新闻: {news}"

        prompt = (
            f"你是A股资深研究员。请根据以下信息，对股票 ({code}) 做一份极度精简的AI简报（50字内），包含：\n"
            f"1. 核心概念: {concepts}\n"
            f"2. 近期新闻: {news}\n"
            f"要求：只提取最重要的利好或利空因素，以及当前异动最可能的原因。语气客观冷酷。"
        )
        try:
            
            from agents.committee import AgentRole
            role_enum = AgentRole.RISK_OFFICER
            summary = await asyncio.wait_for(
                committee_instance._async_llm_call(role_enum, prompt),
                timeout=8.0
            )
            return summary if summary else "AI摘要生成失败"
        except Exception as e:
            logger.warning(f"AI摘要生成失败: {e}")
            return f"核心概念: {concepts} | 近期新闻: {news}"


# 单例
STOCK_NEWS_ANALYZER = StockNewsAnalyzer()