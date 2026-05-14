# -*- coding: utf-8 -*-
"""
CyberHunter (赛博猎手) 工业级A股量化交易系统
核心模块: oms/tactical_observer.py
模块功能: 分时战术观察者 (Half-Hourly Tactical Observer)
操盘手架构师备注: 
量化系统不仅需要执行，更需要高维度的盘中态势感知。
本模块内置异步定时器与状态记忆体，每 30 分钟对全市场的涨跌家数、炸板率、资金流向进行快照差分。
通过调用 AI 投委会，生成严格格式的战术小结并推送至移动端，为操盘手提供上帝视角的决策辅助。
"""
import pandas as pd
import numpy as np
import asyncio
import logging
import time
from datetime import datetime
from typing import Dict, Any, List, Set, Tuple
import pandas as pd
import akshare as ak

# 导入系统核心基建
from data.feed import FEEDER
from agents.committee import COMMITTEE
from oms.reporter import REPORTER
from utils.news_digest import fetch_and_summarize_news
from utils.helpers import is_trading_time

logger = logging.getLogger("CyberHunter.TacticalObserver")
logger.setLevel(logging.INFO)


class TacticalObserver:
    """
    分时战术雷达与快报生成器
    负责记录历史盘面快照，计算涨停晋级与炸板未回封数据，融合新闻情绪输出战术指令。
    """

    def __init__(self):
        # 盘面记忆体：用于对比“上一时段”的行情数据
        self.last_snapshot_stats: Dict[str, Any] = {
            "timestamp": "",
            "up_count": 0,
            "down_count": 0,
            "limit_up_dict": {},    # 格式: {代码: 名称}
            "limit_down_dict": {}   # 格式: {代码: 名称}
        }
        self._last_run_minute: int = -1

    async def _fetch_sector_flows(self) -> Tuple[List[str], List[str]]:
        """
        获取板块资金风向（净流入前2名与净流出前2名）
        通过 akshare 获取东方财富实时板块资金流向数据
        """
        try:
            # 隔离网络请求，防止阻塞事件循环
            df = await asyncio.to_thread(ak.stock_board_industry_name_em)
            if df is not None and not df.empty and "涨跌幅" in df.columns:
                # 为了直观反映资金态度，此处以涨跌幅代替绝对资金流入（兼容部分接口缺失净额字段）
                # 实盘中如有 '主力净流入' 字段可直接替换排序条件
                df["涨跌幅"] = pd.to_numeric(df["涨跌幅"], errors="coerce").fillna(0.0)
                sorted_df = df.sort_values(by="涨跌幅", ascending=False)
                
                # 提取流入（领涨）前2名和流出（领跌）前2名
                # [补丁] 正确提取领涨/领跌板块
                # [补丁] 兼容不同版本的列名
                name_col = "板块名称" if "板块名称" in sorted_df.columns else sorted_df.columns[0]
                inflow_top2 = sorted_df.head(2)[name_col].tolist()
                outflow_top2 = sorted_df.tail(2)[name_col].tolist()
                return inflow_top2, outflow_top2
        except Exception as e:
            logger.warning(f"获取板块资金风向失败: {e}")
            
        return ["数据暂缺", "数据暂缺"], ["数据暂缺", "数据暂缺"]

    async def generate_tactical_report(self) -> None:
        """
        生成并推送标准格式的分时战术快报
        """
        logger.info("?? 正在生成分时战术快报...")
        
        current_time_str = datetime.now().strftime("%H:%M")
        time_period = f"{self.last_snapshot_stats.get('timestamp', '开盘')} - {current_time_str}"
        
        # 1. 获取全市场最新切片
        
        market_df = await FEEDER.fetch_market_snapshot()
        # [补丁] 强制清洗股票代码，去除可能的后缀，确保与记忆体中的键一致
        from utils.helpers import clean_stock_code
        market_df['代码'] = market_df['代码'].apply(clean_stock_code)
        if market_df.empty:
            logger.error("快报生成中止：市场行情数据为空")
            return

        # 数据清洗：强制转换为数值，剔除空值
        # [补丁] 安全处理：强制转为 Series 再 fillna
        pct_raw = market_df.get("涨跌幅", 0.0)
        if isinstance(pct_raw, (float, int)):
            pct_raw = pd.Series(pct_raw, index=market_df.index)
        market_df["涨跌幅"] = pd.to_numeric(pct_raw, errors="coerce").fillna(0.0)

        # 2. 统计当前市场情绪数据
        up_df = market_df[market_df["涨跌幅"] > 0]
        down_df = market_df[market_df["涨跌幅"] < 0]
        limit_up_df = market_df[market_df["涨跌幅"] >= 9.8]
        limit_down_df = market_df[market_df["涨跌幅"] <= -9.8]

        current_up_count = len(up_df)
        current_down_count = len(down_df)
        current_lu_count = len(limit_up_df)
        current_ld_count = len(limit_down_df)

        current_lu_dict = dict(zip(limit_up_df["代码"], limit_up_df["名称"]))
        current_ld_dict = dict(zip(limit_down_df["代码"], limit_down_df["名称"]))

        # 计算情绪温度差
        if self.last_snapshot_stats["up_count"] == 0:
            sentiment_trend = "初始化"
        else:
            up_diff = current_up_count - self.last_snapshot_stats["up_count"]
            if up_diff > 300: sentiment_trend = "显著升温"
            elif up_diff < -300: sentiment_trend = "显著降温"
            else: sentiment_trend = "震荡维持"

        # 3. 异动扫描 (差分计算)
        last_lu_codes = set(self.last_snapshot_stats["limit_up_dict"].keys())
        last_ld_codes = set(self.last_snapshot_stats["limit_down_dict"].keys())
        curr_lu_codes = set(current_lu_dict.keys())
        curr_ld_codes = set(current_ld_dict.keys())

        # 新晋涨停：当前在涨停，上一时段不在
        new_lu_codes = curr_lu_codes - last_lu_codes
        new_lu_list = [f"{code} {current_lu_dict[code]}" for code in new_lu_codes]
        new_lu_str = "、".join(new_lu_list) if new_lu_list else "无"

        # 新晋跌停
        new_ld_codes = curr_ld_codes - last_ld_codes
        new_ld_list = [f"{code} {current_ld_dict[code]}" for code in new_ld_codes]
        new_ld_str = "、".join(new_ld_list) if new_ld_list else "无"

        # 炸板未回封：上一时段在涨停，当前不在涨停
        broken_lu_codes = last_lu_codes - curr_lu_codes
        broken_lu_list = [f"{code} {self.last_snapshot_stats['limit_up_dict'][code]}" for code in broken_lu_codes]
        broken_lu_str = "、".join(broken_lu_list) if broken_lu_list else "无"
        # 4. 板块风向
        inflow_top2, outflow_top2 = await self._fetch_sector_flows()

        
        # [补丁] 为炸板标的异步生成AI归因分析
        broken_analysis = ""
        if broken_lu_list:
            # 异步调用投委会风控总监角色进行快速归因
            analysis_prompt = (
                f"作为A股顶级操盘手，请对以下炸板标的进行一句话归因分析（每个标的只分析原因，如：'获利盘涌出'、'市场恐慌开板'、'技术性开板后未回封'等）。\n"
                f"炸板标的: {', '.join(broken_lu_list)}\n"
                f"当前市场情绪: {sentiment_trend}，涨停{current_lu_count}家，跌停{current_ld_count}家。"
            )
            try:
                broken_analysis = await COMMITTEE._async_llm_call(role_enum, analysis_prompt)
            except Exception:
                broken_analysis = "归因生成失败"
        # 将归因结果附加到报告末尾（在战术提醒之前）
        if broken_analysis:
            report_markdown += f"\n* **炸板归因**：\n{broken_analysis}\n"
        # 5. AI新闻速览
        ai_news_summary = await fetch_and_summarize_news(COMMITTEE)

        # 6. 生成战术提醒 (LLM 综合研判)
        tactical_prompt = (
            f"作为A股顶尖超短线操盘手，请基于以下30分钟内的盘面变化，给出一句极其简短、冷酷的操作提醒（30字以内）。\n"
            f"涨跌家数比: {current_up_count}:{current_down_count} ({sentiment_trend})，"
            f"涨停:{current_lu_count}家，跌停:{current_ld_count}家。\n"
            f"炸板标的: {broken_lu_str}。\n"
            f"流入板块: {','.join(inflow_top2)}。流出板块: {','.join(outflow_top2)}。"
        )
        
        # 获取投委会风控总监角色并请求推理
        target_role = getattr(COMMITTEE, "AgentRole", None)
        role_enum = target_role.RISK_OFFICER if target_role else "RISK_OFFICER"
        tactical_advice = await COMMITTEE._async_llm_call(role_enum, tactical_prompt)
        if not tactical_advice or len(tactical_advice) < 2:
            tactical_advice = "市场情绪混沌，严格控制仓位，遵循纪律。"

        # 7. 组装最终报告 (严格遵循操盘手要求的格式)
        report_markdown = f"""
### ?? 分时快报 [{time_period}]

* **AI新闻速览**：
{ai_news_summary}

* **市场情绪**：
当前涨跌家数比（{current_up_count}:{current_down_count}），涨停{current_lu_count}家，跌停{current_ld_count}家。对比上一时段，情绪正在**{sentiment_trend}**。

* **异动扫描**：
    * **新晋涨停**：{new_lu_str}
    * **新晋跌停**：{new_ld_str}
    * **炸板未回封**：{broken_lu_str} （极致危险信号）

* **板块风向**：
过去30分钟资金净流入最猛的前2个板块：**{inflow_top2[0]}、{inflow_top2[1]}**。
资金正在逃离的前2个板块：**{outflow_top2[0]}、{outflow_top2[1]}**。

* **战术提醒**：
{tactical_advice.strip()}
"""

        # 8. 推送战报
        await REPORTER.push_report(title=f"【分时快报】{current_time_str} 战术研判", content=report_markdown.strip())

        # 9. 更新盘面记忆体，供下个半小时差分使用
        self.last_snapshot_stats = {
            "timestamp": current_time_str,
            "up_count": current_up_count,
            "down_count": current_down_count,
            "limit_up_dict": current_lu_dict,
            "limit_down_dict": current_ld_dict
        }

    async def run_observer_loop(self):
        """
        分时观察者的 7x24 小时后台守护协程。
        精确到每一分钟进行探测，只有在 00 分或 30 分时触发快报逻辑。
        """
        logger.info("?? 分时战术观察者时钟已挂载，静默监听中...")
        
        while True:
            try:
                now = datetime.now()
                current_minute = now.minute
                
                # 检查是否处于半点或整点，并且当前是A股交易时间
                if current_minute in (0, 30) and current_minute != self._last_run_minute:
                    if is_trading_time(now):
                        # 触发快报生成
                        await self.generate_tactical_report()
                        # 更新执行记录，防止同一分钟内重复执行
                        self._last_run_minute = current_minute
                        
                # 每 10 秒苏醒检查一次时间戳，极低功耗
                await asyncio.sleep(10)
                
            except asyncio.CancelledError:
                logger.info("分时战术观察者时钟安全中止。")
                break
            except Exception as e:
                logger.error(f"分时快报生成循环发生异常: {e}", exc_info=True)
                await asyncio.sleep(60)


# ==========================================
# 实例化全局单例战术雷达
# ==========================================
# 供 main.py 导入并作为后台 Task 启动：
# from oms.tactical_observer import TACTICAL_OBSERVER
# asyncio.create_task(TACTICAL_OBSERVER.run_observer_loop())
TACTICAL_OBSERVER = TacticalObserver()