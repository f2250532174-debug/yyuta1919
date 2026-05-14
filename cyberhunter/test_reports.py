# -*- coding: utf-8 -*-
"""
赛博猎手 全情景报告测试脚本
用法: python3 /root/cyberhunter/test_reports.py
"""
import os
os.environ["CYBER_TEST_MODE"] = "1"
import asyncio, logging, sys, pandas as pd, numpy as np
from datetime import datetime
from core.config import CONFIG as GLOBAL_CONFIG
from core.database import DB
from core.event_bus import BROKER
from data.feed import FEEDER
from data.cleanser import CLEANSER
from data.auction import AUCTION_ANALYZER
from utils.market_pulse import MARKET_PULSE
from utils.news_digest import fetch_and_summarize_news
from oms.reporter import REPORTER
from agents.committee import COMMITTEE
from oms.tactical_observer import TACTICAL_OBSERVER
import asyncio
from agents.committee import AgentRole

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("TestReports")

async def main():
    logger.info("构造虚拟市场数据...")
    mock_data = {
        "代码": [f"00000{i}" for i in range(1, 20)] + [f"6000{i}" for i in range(1, 20)],
        "名称": [f"股票{i}" for i in range(1, 39)],
        "最新价": np.random.uniform(5, 50, 38).tolist(),
        "涨跌幅": np.random.uniform(-8, 8, 38).tolist(),
        "量比": np.random.uniform(0.5, 5, 38).tolist(),
        "换手率": np.random.uniform(0.1, 15, 38).tolist(),
        "成交额": np.random.uniform(1e6, 1e9, 38).tolist(),
        "最高": np.random.uniform(5, 50, 38).tolist(),
        "最低": np.random.uniform(5, 50, 38).tolist(),
        "昨收": np.random.uniform(5, 50, 38).tolist(),
    }
    df = pd.DataFrame(mock_data)
    clean_df = CLEANSER.align_market_snapshot(df)
    all_reports = []

    # 1. 竞价分析
    logger.info("测试竞价分析...")
    auction_result = AUCTION_ANALYZER.analyze(clean_df)
    if auction_result and "report" in auction_result:
        all_reports.append(f"### 🌅 竞价战报\n{auction_result['report']}")

    # 2. 市场脉搏
    logger.info("测试市场脉搏...")
    pulse = MARKET_PULSE.generate_pulse_report()
    all_reports.append(pulse)

    try:
        await TACTICAL_OBSERVER.generate_tactical_report()
        tact_prompt = f"基于虚拟数据，写一句分时总结：涨跌比 20:18，涨停 3 家，炸板 1 家。"
        from agents.committee import AgentRole
        role_enum = AgentRole.RISK_OFFICER
        tact_summary = await asyncio.wait_for(
            COMMITTEE._async_llm_call(role_enum, tact_prompt),
            timeout=15.0
        )
        all_reports.append(f"### ⏱️ 分时快报\n{tact_summary}")
    except asyncio.TimeoutError:
        all_reports.append("分时快报生成超时")
    except Exception as e:
        all_reports.append(f"分时快报生成失败: {e}")
    # 4. 午盘总结
    logger.info("测试午盘总结...")
    news = await fetch_and_summarize_news(COMMITTEE)
    noon_prompt = f"虚拟数据：上涨20家，下跌18家，涨停3家。新闻：{news}。写一段午盘总结。"
    try:
        from agents.committee import AgentRole
        role_enum = AgentRole.RISK_OFFICER
        noon_summary = await asyncio.wait_for(
            COMMITTEE._async_llm_call(role_enum, noon_prompt),
            timeout=15.0
        )
        all_reports.append(f"### 🕛 午盘总结\n{noon_summary}")
    except asyncio.TimeoutError:
        all_reports.append("午盘总结生成超时")
    except Exception as e:
        all_reports.append(f"午盘总结生成失败: {e}")
    # 5. 收盘回顾
    logger.info("测试收盘回顾...")
    close_prompt = f"虚拟数据：最终上涨22家，下跌16家，涨停5家，跌停2家。新闻：{news}。写一段收盘复盘。"
    try:
        from agents.committee import AgentRole
        role_enum = AgentRole.RISK_OFFICER
        close_summary = await asyncio.wait_for(
            COMMITTEE._async_llm_call(role_enum, close_prompt),
            timeout=15.0
        )
        all_reports.append(f"### 📕 收盘回顾\n{close_summary}")
    except asyncio.TimeoutError:
        all_reports.append("收盘回顾生成超时")
    except Exception as e:
        all_reports.append(f"收盘回顾生成失败: {e}")

    # 6. 急拉预警测试
    logger.info("测试急拉预警...")
    alert_msg = "⚡测试股票(000001) 5分钟内急拉5.2% | 量比:3.5"
    all_reports.append(f"### ⚡ 急拉预警测试\n{alert_msg}")

    # 合并推送
    final_report = "\n\n---\n\n".join(all_reports)
    print("=" * 60)
    print(final_report)
    print("=" * 60)
    await REPORTER.push_report("🧪 全情景报告测试", final_report)
    logger.info("测试报告已推送。")

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as e:
        import traceback
        traceback.print_exc()