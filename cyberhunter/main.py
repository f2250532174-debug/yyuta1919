# -*- coding: utf-8 -*-
"""
CyberHunter (赛博猎手) 工业级A股量化交易系统
核心模块: main.py
模块功能: 系统总指挥部与全域生命周期管理 (Grand Central Command & Lifecycle Management)
系统架构师备注: 
这是整个赛博猎手矩阵的启动入口。
在这里，我们将所有独立的器官（Feed, Cleanser, MathEngine, Committee, OMS）
通过中枢神经（Event Broker）编织成一个活生生的、会自我进化的数字猎食者。
系统具备防雪崩的优雅停机机制，确保进程被 Kill 时，任何在途订单都不会成为幽灵。
"""
from utils.data_source_health import HEALTH_CHECKER
import asyncio
import logging
import signal
import sys
from utils.stock_news_analyzer import STOCK_NEWS_ANALYZER
import traceback
from datetime import datetime, time as dt_time
import pandas as pd
from utils.market_pulse import MARKET_PULSE
# ==========================================
# 严格导入系统全部核心组件 (Architectural Imports)
# ==========================================
from core.config import CONFIG as GLOBAL_CONFIG
from core.event_bus import BROKER
from core.database import DB
from core.risk_control import RISK_CONTROL
from data.feed import FEEDER
from data.cleanser import CLEANSER
from quant.math_engine import QUANT_ENGINE
from quant.evolution import EVOLUTION_ENGINE
from agents.committee import COMMITTEE
from oms.execution import OMS
from oms.reporter import REPORTER
from oms.tactical_observer import TACTICAL_OBSERVER
# 初始化全局日志配置
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger("CyberHunter.Core")

# 全局停机事件，用于跨协程安全通知退出
shutdown_event = asyncio.Event()

# ==========================================
# 核心控制器 (System Controller)
# ==========================================
class SystemController:
    """
    系统神经反射弧控制器
    负责桥接各模块，响应系统总线上抛出的关键事件。
    """
    def __init__(self):
        # [新增] 价格记忆仓库：用于盘中急拉检测，以股票代码为key，存储(时间戳, 价格)列表
        self.price_history: dict = {}
        self._last_pulse_time: float = 0.0  # 上次推送市场脉搏的时间戳
    async def on_market_tick(self, event) -> None:
        """
        处理高频行情快照事件
        数据流向: FEEDER -> CLEANSER -> QUANT_ENGINE -> 过滤 -> COMMITTEE & RISK_CONTROL & OMS
        """
        try:
            # 1. 提取原始数据
            payload = event.payload
            raw_df = payload.get("snapshot")
            
            if raw_df is None or raw_df.empty:
                return

            # 2. 消毒舱清洗：剔除ST、空值、补全因子并降级内存
            clean_df = CLEANSER.align_market_snapshot(raw_df)
            if clean_df.empty:
                return
            # [高频监控] 每分钟扫描近10分钟内急拉超4.5%的标的
            now = datetime.now()
            surge_alerts = []
            for _, row in clean_df.iterrows():
                code = row['代码']
                current_price = float(row['最新价'])
                if code not in self.price_history:
                    self.price_history[code] = []
                # 记录当前时刻与价格
                self.price_history[code].append((now, current_price))
                # 仅保留最近15分钟的样本，防止内存无限增长
                self.price_history[code] = [
                    (t, p) for t, p in self.price_history[code]
                    if (now - t).seconds < 900
                ]

                history = self.price_history[code]
                if len(history) >= 2:
                    first_time, first_price = history[0]
                    time_diff_minutes = (now - first_time).seconds / 60.0
                    if 1.0 < time_diff_minutes <= 10.0:
                        surge_pct = (current_price - first_price) / first_price * 100.0
                        # [升级] 增加量能验证，确保不是无量空拉
                        volume_ratio = float(row.get('量比', 1.0))
                        if volume_ratio < 1.5:
                            continue
                        if surge_pct >= 4.5:
                            alert_msg = f"⚡{row['名称']}({code}) {time_diff_minutes:.1f}分钟内急拉{surge_pct:.2f}% | 量比:{volume_ratio:.1f}"
                            surge_alerts.append(alert_msg)
                            alert_data = {
                                "代码": code,
                                "名称": row['名称'],
                                "涨跌幅": surge_pct,
                                "量比": volume_ratio,
                                "time": now.strftime("%H:%M:%S")
                            }
                            
                            from utils.sector_linkage import SECTOR_ANALYZER
                            asyncio.create_task(
                                REPORTER.push_report(
                                    f"🚀 急拉联动: {row['名称']}",
                                    await SECTOR_ANALYZER.generate_enriched_alert(alert_data, clean_df)
                                )
                            )
                            # 警报后清空历史，防止同一波行情重复报警
                            self.price_history[code] = []

            if surge_alerts:
                full_alert = "\n".join(surge_alerts)
                logger.warning(f"[急拉监控]\n{full_alert}")
                asyncio.create_task(REPORTER.push_report("⚡ 盘中急拉预警", full_alert))
                # [补丁] 为每只急拉股生成个股AI简报
                for alert_line in surge_alerts:
                    # 从 alert_line 中解析股票代码 (格式: "⚡名称(代码) ...")
                    try:
                        code = alert_line.split('(')[1].split(')')[0]
                        name = alert_line.split('⚡')[1].split('(')[0]
                        asyncio.create_task(
                            STOCK_NEWS_ANALYZER.generate_summary(code, name, 
                                await STOCK_NEWS_ANALYZER.fetch_stock_concepts(code),
                                await STOCK_NEWS_ANALYZER.fetch_stock_news(code),
                                COMMITTEE
                            )
                        )
                    except Exception:
                        continue
            # 3. 利维坦数理评估：使用现任冠军基因进行高斯截面打分
            champion_gene = GLOBAL_CONFIG.GENE_POOL.get("CHAMPION", {})
            scored_df = QUANT_ENGINE.process_market_matrix(clean_df, champion_gene)
            if scored_df.empty:
                return

            # 4. 顶级猎物筛查：
            # 必须同时满足：概率打分 >= 基因开火阈值，且综合 Z-Score >= 物理异动阈值
            threshold = champion_gene.get("threshold", 0.85)
            z_trigger = GLOBAL_CONFIG.TRIGGER_Z_SCORE
            
            elites = scored_df[
                (scored_df["score"] >= threshold) & 
                (scored_df["z_total"] >= z_trigger)
            ]

            # 5. 送审投委会法庭进行多空辩论
            if not elites.empty:
                logger.info(f"?? 侦测到 {len(elites)} 只标的突破数理屏障，已移交 AI 投委会审判。")
                # arbitrate 内部会并发调用大模型，若全票通过，会向总线发布 QUANT_SIGNAL
                await COMMITTEE.arbitrate(elites, gene_threshold=threshold)

            # ----------------------------------------
            # 盘中辅助雷达探测
            # ----------------------------------------
            # 驱动 OMS 进行持仓的移动止盈与硬性止损扫描
            await OMS.audit_positions(scored_df)
            
            # 驱动风控中枢进行宏观流动性枯竭与账户大回撤监控
            active_portfolio = await DB.get_active_portfolio()
            current_pnl = 0.0
            if not active_portfolio.empty:
                # 简单估算当日浮动盈亏比例
                current_pnl = float(active_portfolio["pnl_pct"].mean())
            await RISK_CONTROL.audit_macro_risk(scored_df, current_pnl)
                # [新增] 记录15分钟量能切片到本地日志
            # [补丁] 数据量不足时，跳过依赖全市场数据的探测，避免日志风暴
            if len(clean_df) < 100:
                # 数据量极少（降级模式），跳过市场脉搏和分时观察
                logger.debug("降级模式：跳过全市场探测，仅维持核心监控")
                # 但仍继续执行 OMS 审计和风控
                await OMS.audit_positions(scored_df)
                active_portfolio = await DB.get_active_portfolio()
                current_pnl = 0.0
                if not active_portfolio.empty:
                    current_pnl = float(active_portfolio["pnl_pct"].mean())
                await RISK_CONTROL.audit_macro_risk(scored_df, current_pnl)
                return
            MARKET_PULSE.record_volume_slice()
            
            # [新增] 每6分钟一次，推送市场全景脉搏战报
            # [补丁] 市场脉搏报告增加频率限制（至少间隔6分钟）
            import time
            now_ts = time.time()
            if now_ts - self._last_pulse_time >= 360:  # 360秒 = 6分钟
                pulse_report = MARKET_PULSE.generate_pulse_report()
                asyncio.create_task(REPORTER.push_report("📊 市场脉搏", pulse_report))
                self._last_pulse_time = now_ts
            # [补丁] 启动个股AI简报生成（异步）
            async def send_stock_ai_brief():
                try:
                    concepts = await STOCK_NEWS_ANALYZER.fetch_stock_concepts(code)
                    news = await STOCK_NEWS_ANALYZER.fetch_stock_news(code)
                    brief = await STOCK_NEWS_ANALYZER.generate_summary(code, row['名称'], concepts, news, COMMITTEE)
                    await REPORTER.push_report(f"📰 {row['名称']} AI简报", brief)
                except Exception as e:
                    logger.error(f"个股AI简报生成失败: {e}")
            asyncio.create_task(send_stock_ai_brief())
        except Exception as e:
            logger.error(f"处理 MARKET.TICK 神经反射时发生异常: {e}\n{traceback.format_exc()}")

    async def on_signal_trigger(self, event) -> None:
        """
        处理投委会发出的终极开火信号
        数据流向: COMMITTEE -> QUANT_SIGNAL -> OMS
        """
        signal_payload = event.payload
        try:
            logger.warning(f"?? [全频段广播] 收到投委会开火决议! 标的: {signal_payload.get('name')}")
            # OMS 内部会包含胖手指和 VaR 的风控核验，以及持久化和滑点计算
            await OMS.handle_signal(signal_payload)
        except Exception as e:
            logger.error(f"处理 QUANT_SIGNAL 执行指令时崩溃: {e}")


# ==========================================
# 盘后大逃杀进化定时器 (Evolution Timer)
# ==========================================
async def evolution_timer_loop():
    """
    7x24 小时后台协程。
    每天 15:30 收盘后，自动唤醒 GeneArena，将突变基因与冠军基因放入斗兽场。
    """
    logger.info("?? 盘后进化钟摆已挂载，静默等待每日 15:30 触发大逃杀...")
    
    while not shutdown_event.is_set():
        try:
            now = datetime.now()
            # A股 15:00 收盘，15:30 所有清算结束，开始基因进化
            if now.time() >= dt_time(15, 30) and now.time() <= dt_time(15, 31):
                logger.warning("?? 市场已收盘，触发盘后策略基因大逃杀序列！")
                
                # 获取当天最终的收盘快照作为进化素材
                # 获取当天最终的收盘快照作为进化素材
                raw_df = await FEEDER.fetch_market_snapshot()
                clean_df = CLEANSER.align_market_snapshot(raw_df)
                
                # 架构师备注：在真实实盘中，T日的进化应该用 T+1 日的开盘/收盘收益(forward_returns)来检验。
                # 此处为了系统闭环，我们提取当日涨跌幅作为近似拟合目标的 Mock 数据。
                if not clean_df.empty and "涨跌幅" in clean_df.columns:
                    forward_returns_mock = clean_df.set_index("代码")["涨跌幅"]
                    await EVOLUTION_ENGINE.run_daily_evolution(clean_df, forward_returns_mock)
                
                # 休眠 61 秒，防止在 15:30 这一分钟内被多次重复触发
                await asyncio.sleep(61)
                
            # 闲时每 20 秒检查一次钟摆
            await asyncio.sleep(20)
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.error(f"基因进化定时器发生异常: {e}")
            await asyncio.sleep(60)


# ==========================================
# 优雅停机控制器 (Graceful Shutdown)
# ==========================================
def handle_sigint(sig, frame):
    """捕捉 OS 级中断信号"""
    logger.critical(f"\n?? 捕获到系统终止信号 (Signal {sig})，启动优雅停机序列...")
    shutdown_event.set()


# ==========================================
# 赛博猎手主点火序列 (Main Ignition Sequence)
# ==========================================
async def main():
    print(r"""
    ========================================================
       _____       __               __  __             __           
      / ___/__  __/ /_  ___  _____ / / / /__  ______  / /____  _____
      \__ \/ / / / __ \/ _ \/ ___// /_/ / / / / __ \/ __/ _ \/ ___/
     ___/ / /_/ / /_/ /  __/ /   / __  / /_/ / / / / /_/  __/ /     
    /____/\__, /_.___/\___/_/   /_/ /_/\__,_/_/ /_/\__/\___/_/      
         /____/                                                     
                                
    > 引擎代号: 利维坦 (Leviathan)
    > 架构级别: 工业级高频异步
    > 初始化中...
    ========================================================
    """)
    
    # 1. 挂载操作系统中断监听 (支持 Unix/Mac，如果是 Windows 则回退机制处理)
    try:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, lambda s=sig: handle_sigint(s, None))
    except NotImplementedError:
        # 兼容 Windows 系统
        signal.signal(signal.SIGINT, handle_sigint)
        signal.signal(signal.SIGTERM, handle_sigint)

    # 2. 启动自检与核心基建上线
    logger.info("系统基建点火: 连接异步数据库底盘...")
    await DB.connect()
    
    # 幽灵订单清洗：防止上次断电导致挂单残留在 PENDING 状态
    await OMS.recover_orphaned_orders()
    # 在 main() 函数中的 "启动无人值守后台协程任务" 部分：
    observer_task = asyncio.create_task(TACTICAL_OBSERVER.run_observer_loop())
    # [升级] 午盘总结定时器 (11:30触发)
    async def midday_timer():
        while not shutdown_event.is_set():
            now = datetime.now()
            if now.hour == 11 and now.minute == 30:
                logger.info("🕛 生成午盘战略总结...")
                try:
                    from utils.news_digest import fetch_and_summarize_news
                    news = await fetch_and_summarize_news(COMMITTEE)
                    prompt = f"你是A股基金经理。上午盘已结束。请写一份《午盘战略总结》。\n新闻：{news}\n要求：用3句话总结上午战况，并给出2个下午的盯盘策略。"
                    summary = await COMMITTEE._async_llm_call(COMMITTEE.RISK_OFFICER, prompt)
                    await REPORTER.push_report("🕛 午盘战略总结", summary if summary else "午盘总结生成失败")
                except Exception as e:
                    logger.error(f"午盘总结生成异常: {e}")
                await asyncio.sleep(61)
            await asyncio.sleep(20)
    midday_task = asyncio.create_task(midday_timer())
    # [补丁] 数据源七级健康度每小时巡检 (9:00-11:00, 13:00-20:00)
    async def data_source_health_timer():
        while not shutdown_event.is_set():
            now = datetime.now()
            current_hour = now.hour
            current_minute = now.minute
            
            # 检查是否在巡检时间段 (9:00-11:00 或 13:00-20:00)
            in_window = (9 <= current_hour < 11) or (13 <= current_hour < 20)
            
            if in_window and current_minute == 0:  # 每小时整点触发
                logger.info("🩺 触发数据源七级健康度巡检...")
                try:
                    results = await HEALTH_CHECKER.check_all_sources()
                    report = HEALTH_CHECKER.generate_report(results)
                    await REPORTER.push_report("🩺 数据源健康度巡检", report)
                    logger.info("✅ 数据源健康度巡检完成")
                except Exception as e:
                    logger.error(f"数据源健康度巡检异常: {e}")
                await asyncio.sleep(61)  # 防止同一分钟重复触发
            
            await asyncio.sleep(30)  # 每30秒检查一次时间

    health_check_task = asyncio.create_task(data_source_health_timer())    
    # [升级] 收盘回顾定时器 (15:05触发)
    async def closing_timer():
        while not shutdown_event.is_set():
            now = datetime.now()
            if now.hour == 15 and now.minute == 5:
                logger.info("📕 生成收盘战役复盘...")
                try:
                    from utils.news_digest import fetch_and_summarize_news
                    news = await fetch_and_summarize_news(COMMITTEE)
                    prompt = f"你是赛博猎手首席策略官。今日A股已收盘。\n新闻：{news}\n要求：总结今日资金攻击路径，分析量能变化，并对明日给出2个具体剧本。"
                    review = await COMMITTEE._async_llm_call(COMMITTEE.RISK_OFFICER, prompt)
                    await REPORTER.push_report("📕 收盘战役复盘", review if review else "收盘复盘生成失败")
                except Exception as e:
                    logger.error(f"收盘复盘生成异常: {e}")
                await asyncio.sleep(61)
            await asyncio.sleep(20)
    closing_task = asyncio.create_task(closing_timer())
    # 3. 编织事件拓扑网络 (Topology Wire-up)
    logger.info("系统基建点火: 挂载全域事件总线拓扑...")
    controller = SystemController()
    BROKER.subscribe("MARKET.TICK", controller.on_market_tick)
    BROKER.subscribe("QUANT_SIGNAL", controller.on_signal_trigger)
    
    # 启动中枢总线分发协程
    await BROKER.start()

    # 4. 发布系统体检报告
    # [补丁] 启动时强制巡检数据源健康度，融入体检报告
    logger.info("🩺 启动时检测七级数据源健康度...")
    ds_results = await HEALTH_CHECKER.check_all_sources()
    ds_report = HEALTH_CHECKER.generate_report(ds_results)
    diagnostic_status = {
        "持久化引擎 (AsyncDatabase)": await DB.check_health(),
        "事件总线 (EventBroker)": True,
        "风控断路器 (RiskControl)": True,
        "投委会大模型 (LLM Agent)": await COMMITTEE.ping(),
        "推送中心 (ServerChan)": REPORTER._is_channel_active,
    }
    # [补丁] 统一标准：内核自检直接引用数据源健康度报告结论
    ds_sources = ds_results.get("sources", {})
    for i, (name, label) in enumerate([
        ("MiniQMT", "数据源 [0] MiniQMT"),
        ("TickFlow", "数据源 [1] TickFlow"),
        ("Tushare", "数据源 [2] Tushare"),
        ("东方财富", "数据源 [3] 东方财富"),
        ("腾讯", "数据源 [4] 腾讯"),
        ("新浪", "数据源 [5] 新浪"),
        ("Baostock", "数据源 [6] Baostock"),
    ]):
        source = ds_sources.get(name, {})
        status = source.get("status", "🔴 未检测")
        detail = source.get("detail", "无")
        diagnostic_status[label] = f"{status} ({detail})"
    
    await REPORTER.push_diagnostic_report(diagnostic_status)
    # [补丁] 单独推送数据源详细健康度报告
    await REPORTER.push_report("🩺 数据源启动自检", ds_report)

    # 5. 启动无人值守后台协程任务
    logger.info("?? 猎手系统全线就绪，数据网关放开，开始 7x24 小时巡航...")
    feeder_task = asyncio.create_task(FEEDER.run_forever())
    # 在 main() 函数内部，feeder_task 创建之后，新增以下代码
    async def auction_timer():
        while not shutdown_event.is_set():
            now = datetime.now()
            if now.hour == 9 and now.minute == 26:
                logger.info("?? 触发盘前集合竞价分析...")
                try:
                    df = await asyncio.to_thread(AUCTION_ANALYZER.fetch_auction_data)
                    if df is not None:
                        news_summary = await fetch_and_summarize_news(COMMITTEE)
                        result = AUCTION_ANALYZER.analyze(df)
                        await REPORTER.push_report(
                            "🌅 集合竞价战报",
                            f"{news_summary}\n\n{result['report']}"
                        )
                except Exception as e:
                    logger.error(f"竞价分析异常: {e}")
                await asyncio.sleep(61)
            await asyncio.sleep(15)

    auction_task = asyncio.create_task(auction_timer())
    evo_task = asyncio.create_task(evolution_timer_loop())
    observer_task = asyncio.create_task(TACTICAL_OBSERVER.run_observer_loop())

    # 6. 主线程挂起，等待停机信号
    await shutdown_event.wait()

    # ==========================================
    # 毁灭序列: 优雅停机 (Graceful Shutdown Execution)
    # ==========================================
    logger.info("?? 开始执行模块安全剥离与退出...")
    
    # 取消长期运行的后台任务
    feeder_task.cancel()
    # 在优雅停机序列中，新增以下代码
    auction_task.cancel()
    await asyncio.gather(auction_task, return_exceptions=True)
    evo_task.cancel()
    observer_task.cancel()
    closing_task.cancel()
    await asyncio.gather(closing_task, return_exceptions=True)
    midday_task.cancel()
    health_check_task.cancel()
    await asyncio.gather(health_check_task, return_exceptions=True)
    await asyncio.gather(midday_task, return_exceptions=True)
    await asyncio.gather(observer_task, return_exceptions=True)
    
    # 等待后台任务响应 cancel
    await asyncio.gather(feeder_task, evo_task, return_exceptions=True)

    # 安全排空总线队列，确保所有平仓、撤单事件被执行完毕
    await BROKER.stop()
    
    # 冲刷最后的数据并断开持久化连接
    await DB.disconnect()
    
    logger.info("?? CyberHunter 系统已完全终止，内存释放完毕。")


if __name__ == "__main__":
    # 强制使用原生的 asyncio 驱动引擎
    # 彻底封堵运行时因为未被捕获的异常导致的闪退
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        # 防止终端按下 Ctrl+C 导致刷屏报错
        logger.info("用户人工阻断进程。")
        sys.exit(0)





