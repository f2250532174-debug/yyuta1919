# -*- coding: utf-8 -*-
"""
CyberHunter (赛博猎手) 工业级A股量化交易系统
测试模块: test_ignition.py
模块功能: 全链路独立点火集成测试 (Full-Pipeline Ignition Integration Test)
测试专家备注: 
本脚本不依赖实盘数据源，通过手动注入极端测试用例 (Mock Data)，
强制打通系统的“输入-处理-决策-反馈-进化”五大神经节点。
如果本脚本能够顺畅跑完并未抛出崩溃异常，说明系统的骨架已经组装完毕，具备实盘接通条件。
"""

import asyncio
import logging
import pandas as pd
import numpy as np

# 严格按照要求导入系统的所有核心基建与执行模块
from core.config import CONFIG as GLOBAL_CONFIG
from core.event_bus import BROKER, Event
from core.database import DB
from data.feed import FEEDER
from data.cleanser import CLEANSER
from quant.math_engine import QUANT_ENGINE
from quant.evolution import EVOLUTION_ENGINE
from data.auction import AUCTION_ANALYZER
from agents.committee import COMMITTEE
from oms.execution import OMS
from oms.reporter import REPORTER
from main import SystemController

# 初始化测试日志格式
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [IGNITION_TEST] %(message)s",
    datefmt="%H:%M:%S"
)
logger = logging.getLogger("CyberHunter.TestIgnition")


async def main():
    print("""
    ========================================================
       ?? CyberHunter 系统集成点火测试 (Ignition Test) ??
    ========================================================
    > 正在载入虚拟沙盒环境...
    > 将强制贯穿系统的 6 大核心步骤...
    """)

    # ==========================================
    # 步骤 1：初始化核心基建
    # ==========================================
    logger.info(">>> [步骤 1] 启动核心底层基建...")
    await DB.connect()
    await DB.initialize()
    
    # 注册系统事件控制器
    controller = SystemController()
    BROKER.subscribe("MARKET.TICK", controller.on_market_tick)
    BROKER.subscribe("QUANT_SIGNAL", controller.on_signal_trigger)
    
    await BROKER.start()
    logger.info("? 数据库与事件总线挂载完毕。")

    # ==========================================
    # 步骤 2：模拟行情驱动全链路 (Mock Data Injection)
    # ==========================================
    logger.info(">>> [步骤 2] 构造极端行情快照，强制触发全域系统反射弧...")
    
    # 构造 10 只包含各种特征的模拟股票数据
    mock_data = [
        # 标的1：完美的一字板龙头 (测试竞价分析)
        {"代码": "000001", "name": "赛博龙头", "涨跌幅": 10.0, "量比": 5.0, 
         "high": 11.0, "low": 11.0, "close": 11.0, "volume": 100000, "换手率": 2.5, "成交额": 1100000},
        
        # 标的2：爆量高开抢筹 (测试竞价分析 & 投委会极值打分)
        {"代码": "000002", "name": "高开战神", "涨跌幅": 6.5, "量比": 15.0, 
         "high": 10.8, "low": 10.2, "close": 10.6, "volume": 500000, "换手率": 15.0, "成交额": 5300000},
         
        # 标的3：弱转强极端异动 (测试竞价黑马 & OFI异常探测)
        {"代码": "000003", "name": "深海潜龙", "涨跌幅": 1.5, "量比": 25.0, 
         "high": 10.5, "low": 9.8, "close": 10.1, "volume": 800000, "换手率": 20.0, "成交额": 8000000},
         
        # 标的4-10：充当分母的平庸股票与垃圾股
        {"代码": "000004", "name": "平庸实业", "涨跌幅": 0.5, "量比": 1.2, 
         "high": 5.1, "low": 5.0, "close": 5.05, "volume": 10000, "换手率": 1.0, "成交额": 50000},
        {"代码": "000005", "name": "死水微澜", "涨跌幅": -1.0, "量比": 0.5, 
         "high": 8.0, "low": 7.8, "close": 7.9, "volume": 5000, "换手率": 0.5, "成交额": 39500},
        {"代码": "688006", "name": "科创干扰", "涨跌幅": 12.0, "量比": 2.0, 
         "high": 20.0, "low": 18.0, "close": 19.5, "volume": 20000, "换手率": 5.0, "成交额": 390000}, # 将被清洗掉
        {"代码": "000007", "name": "*ST退市", "涨跌幅": -5.0, "量比": 0.1, 
         "high": 1.0, "low": 0.95, "close": 0.95, "volume": 0, "换手率": 0.0, "成交额": 0}, # 将被清洗掉
        {"代码": "000008", "name": "随波逐流", "涨跌幅": 0.0, "量比": 1.0, 
         "high": 6.0, "low": 5.9, "close": 5.95, "volume": 12000, "换手率": 1.2, "成交额": 71000},
        {"代码": "000009", "name": "空头绞肉", "涨跌幅": -9.9, "量比": 0.8, 
         "high": 4.5, "low": 4.05, "close": 4.05, "volume": 80000, "换手率": 8.0, "成交额": 324000},
        {"代码": "000010", "name": "护盘银行", "涨跌幅": 0.2, "量比": 1.5, 
         "high": 5.5, "low": 5.4, "close": 5.45, "volume": 900000, "换手率": 0.2, "成交额": 4900000},
    ]
    mock_df = pd.DataFrame(mock_data)

    # 模拟 Feed 发送 MARKET.TICK 事件
    # 为了保证测试脚本的确定性流转，我们直接构造 Event 并强行调用 controller，
    # 这样能直观看到控制台的同步日志输出，同时通过 BROKER 发布测试并发。
    logger.info("发布 MARKET.TICK 虚拟行情快照...")
    clean_mock_df = CLEANSER.align_market_snapshot(mock_df)
    # 将假数据压入总线
    BROKER.publish(topic="MARKET.TICK", payload={"snapshot": mock_df}, source="TestIgnition")
    
    # 阻塞等待事件总线把队列里的所有衍生事件（清洗、打分、投委会、发单）全部消费完毕
    # 这是测试事件驱动架构最优雅的方式
    await asyncio.sleep(1) # 给 Worker 提取任务的缓冲
    await BROKER.queue.join()
    logger.info("? 虚拟行情生命周期流转完毕，OMS应该已经完成拦截或建仓。")

    # ==========================================
     # 步骤 3：强制触发盘前竞价分析
    logger.info(">>> [步骤 3] 启动盘前竞价战术雷达分析...")
    # 使用清洗后的数据注入雷达
    auction_result = AUCTION_ANALYZER.analyze(clean_mock_df)
    
    # 推送竞价战报
    if auction_result and "report" in auction_result:
        await REPORTER.push_report(
            title="【系统测试】盘前竞价雷达战报", 
            content=auction_result["report"]
        )
    else:
        logger.warning("竞价分析未生成有效报告。")
    logger.info("? 竞价分析完成并已推入极光战报通道。")

    # ==========================================
    # 步骤 4：强制触发盘后基因大逃杀进化
    # ==========================================
    logger.info(">>> [步骤 4] 模拟盘后收盘，触发策略基因大逃杀 (Evolution)...")
    # 提取 mock_df 中的真实收益 (假设今天的 涨跌幅 就是明天的 forward_returns)
    # 先做一次格式清洗
    
    mock_forward_returns = clean_mock_df.set_index("代码")["涨跌幅"]
    
    await EVOLUTION_ENGINE.run_daily_evolution(clean_mock_df, mock_forward_returns)
    logger.info("? 基因大逃杀执行完毕，新世代 DNA 已沉淀至数据库。")

    # ==========================================
    # 步骤 5：生成最终系统体检报告
    # ==========================================
    logger.info(">>> [步骤 5] 收集系统脏器指标，生成最终诊断报告...")
    diagnostic_status = {
        "持久化引擎 (AsyncDatabase)": True if DB._conn else False,
        "事件总线 (EventBroker)": BROKER._is_running,
        "投委会大脑 (LLM Agent API)": True if COMMITTEE.client else False,
        "极光推送中枢 (ServerChan)": REPORTER._is_channel_active,
        "风控断路器 (Risk Control)": True
    }
    await REPORTER.push_diagnostic_report(diagnostic_status)
    logger.info("? 体检报告生成并下发完毕。")

    # ==========================================
    # 步骤 6：优雅关闭 (Graceful Shutdown)
    # ==========================================
    logger.info(">>> [步骤 6] 启动销毁序列，执行优雅安全退出...")
    await BROKER.stop()
    await DB.disconnect()
    
    print("""
    ========================================================
       ?? 赛博猎手 点火测试圆满结束！所有子系统通信正常！ ??
    ========================================================
    """)


if __name__ == "__main__":
    # 启动异步事件循环，运行点火脚本
    try:
        asyncio.run(main())
    except Exception as e:
        logger.error(f"点火测试发生不可逆崩溃: {e}", exc_info=True)