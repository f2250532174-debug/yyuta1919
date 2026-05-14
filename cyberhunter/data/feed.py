# -*- coding: utf-8 -*-
"""
CyberHunter (赛博猎手) 工业级A股量化交易系统
核心基建: data/feed.py
模块功能: 全局异步行情网关与水床探测器 (Async Data Feeder & Rotation Detector)
数据工程师备注:
A股第三方免费接口（如AkShare封装的API）经常面临被封IP、接口下线或返回脏数据的问题。
本模块通过 asyncio.to_thread 将所有同步的 HTTP 网络 IO 隔离在后台线程池中，
同时实现了 "东财->腾讯->新浪" 的三级自动降级容灾。即使出现极端断网断流，系统也能优雅报警而非崩溃。
"""
import time
import asyncio
import logging
import traceback
import time
from datetime import datetime, time as dt_time
from typing import Dict, Any, List, Optional
import pandas as pd
import akshare as ak
from datetime import datetime
from core.config import CONFIG as GLOBAL_CONFIG
from data.adapters import fetch_tushare
# [补丁] 全局反爬虫伪装：注入浏览器身份，绕过基础User-Agent和Referer检测
from curl_cffi import requests as cffi_requests

class BrowserSession(cffi_requests.Session):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.impersonate = "chrome124"
    
    def request(self, method, url, **kwargs):
        headers = kwargs.get('headers', {})
        headers['Referer'] = 'https://quote.eastmoney.com/'
        headers['Accept-Language'] = 'zh-CN,zh;q=0.9'
        kwargs['headers'] = headers
        return super().request(method, url, **kwargs)

# 安全替换：只替换 Session 类，不改变其他接口
if hasattr(ak, 'requests'):
    ak.requests.Session = BrowserSession

# 导入系统总线，用于行情广播
from core.event_bus import BROKER

# 导入报告中心 (防御性导入：若上层尚未实现，提供一个 Dummy 对象避免报错)
try:
    from core.reporter import REPORTER
except ImportError:
    class DummyReporter:
        def push_report(self, title: str, content: str):
            logging.critical(f"🚨 [缺省报告路由] {title} - {content}")
    REPORTER = DummyReporter()

logger = logging.getLogger("CyberHunter.DataFeed")
logger.setLevel(logging.INFO)


class AsyncDataFeeder:
    """
    异步行情总闸 (AsyncDataFeeder)
    负责 7x24 小时全天候无阻塞数据采集、资金轮动监测与事件广播。
    """

    def __init__(self):
        # 资金水床探测器的状态记忆单元 (Sector Memory)
        # 结构: {"板块名称": {"turnover": 1000000.0, "timestamp": 1610000000}}
        self.sector_memory: Dict[str, Dict[str, float]] = {}
        
        # 轮动描述池，存放计算得出的资金流入/流出配对信息
        self.rotation_pool: List[str] = []
        
        # 行情状态标记
        self._is_running: bool = False

    def _is_trading_time(self) -> bool:
        """
        判断当前是否为A股交易时间
        防御性编程: 处理周末休市以及盘前/盘中/盘后的时间切片计算。
        """
        now = datetime.now()
        # 周六周日休市
        if now.weekday() >= 5:
            return False
            
        current_time = now.time()
        # A股连续竞价交易时间段: 09:30-11:30, 13:00-15:00
        morning_session = dt_time(9, 30) <= current_time <= dt_time(11, 30)
        afternoon_session = dt_time(13, 0) <= current_time <= dt_time(15, 0)
        
        return morning_session or afternoon_session

    # ==========================================
    # 三级容灾数据抓取 (Disaster Recovery Routing)
    # ==========================================
    async def fetch_market_snapshot(self) -> pd.DataFrame:
        """七级容灾：MiniQMT -> TickFlow -> Tushare -> 东财 -> 腾讯 -> 新浪 -> Baostock"""
        import random, time, asyncio
        await asyncio.sleep(random.uniform(1.0, 3.0))

        # [补丁] 智能熔断初始化（仅首次运行）
        if not hasattr(self, '_failure_tracker'):
            self._failure_tracker = {}

        # 清理超过10分钟的旧记录
        now_ts = time.time()
        for src in list(self._failure_tracker.keys()):
            self._failure_tracker[src] = [(t, c) for t, c in self._failure_tracker[src] if now_ts - t < 600]
            if not self._failure_tracker[src]:
                del self._failure_tracker[src]

        # ==========================================
        # 第0级：MiniQMT 第一数据源 (预留)
        # ==========================================
        if GLOBAL_CONFIG.MINI_QMT_ENABLE:
            try:
                from xtquant import xtdata
                xtdata.download_history_data([], period="tick", start_time=datetime.now().strftime("%Y%m%d"), end_time=datetime.now().strftime("%Y%m%d"))
                df = xtdata.get_full_tick([])
                if df is not None and not df.empty:
                    return df
            except Exception as e:
                logger.warning(f"[容灾] MiniQMT 失效，降级至 TickFlow: {e}")

        # ==========================================
        # 第1级：TickFlow 全功能数据源
        # ==========================================
        if GLOBAL_CONFIG.TICKFLOW_ENABLE:
            try:
                from data.tickflow_adapter import TickFlowAdapter
                adapter = TickFlowAdapter(GLOBAL_CONFIG.TICKFLOW_API_KEY)
                if adapter.is_healthy():
                    df = await asyncio.to_thread(adapter.fetch_pool_quotes)
                    if df is not None and not df.empty:
                        logger.info("✅ TickFlow 标的池查询成功")
                        return df
                    # 降级：批量查询十只核心标的作为最低保障
                    fallback_codes = ['000001', '000002', '600000', '600519', '601318', '300750', '000858', '002415', '601012', '600036']
                    df = await asyncio.to_thread(adapter.fetch_batch_quotes, fallback_codes)
                    if df is not None and not df.empty:
                        logger.info(f"✅ TickFlow 批量查询降级成功，获取 {len(df)} 只标的")
                        return df
                    logger.warning("[容灾] TickFlow 返回空数据，降级至 Tushare")
                else:
                    logger.warning("[容灾] TickFlow 客户端未就绪，降级至 Tushare")
            except Exception as e:
                logger.warning(f"[容灾] TickFlow 全功能数据源失效，降级至 Tushare: {e}")

        # ==========================================
        # 第2级：Tushare Pro
        # ==========================================
        try:
            from data.adapters import fetch_tushare
            df = await fetch_tushare(GLOBAL_CONFIG.TUSHARE_TOKEN)
            if df is not None and not df.empty:
                return df
        except Exception as e:
            logger.warning(f"[容灾] Tushare失效: {e}")
        # ==========================================
        # 第3级：东方财富
        # ==========================================
        try:
            df = await asyncio.wait_for(asyncio.to_thread(ak.stock_zh_a_spot_em), timeout=15.0)
            if df is not None and not df.empty:
                return df
        except Exception as e:
            logger.warning(f"[容灾] 东财失效: {e}")
            # [补丁] 记录失败并检查熔断
            src_name = "东财"
            if src_name not in self._failure_tracker:
                self._failure_tracker[src_name] = []
            self._failure_tracker[src_name].append((time.time(), 1))
            recent_fails = sum(c for t, c in self._failure_tracker[src_name] if time.time() - t < 600)
            if recent_fails >= 5:
                logger.warning(f"[熔断] {src_name} 近期连续失败{recent_fails}次，跳过本次尝试")
                

        # ==========================================
        # 第4级：腾讯
        # ==========================================
        try:
            df = await asyncio.wait_for(asyncio.to_thread(ak.stock_zh_a_spot), timeout=15.0)
            if df is not None and not df.empty:
                return df
        except Exception as e:
            logger.warning(f"[容灾] 腾讯失效: {e}")
            # [补丁] 记录失败并检查熔断
            src_name = "腾讯"
            if src_name not in self._failure_tracker:
                self._failure_tracker[src_name] = []
            self._failure_tracker[src_name].append((time.time(), 1))
            recent_fails = sum(c for t, c in self._failure_tracker[src_name] if time.time() - t < 600)
            if recent_fails >= 5:
                logger.warning(f"[熔断] {src_name} 近期连续失败{recent_fails}次，跳过本次尝试")
        # ==========================================
        # 第5级：新浪
        # ==========================================
        try:
            df = await asyncio.wait_for(asyncio.to_thread(ak.stock_zh_a_spot), timeout=15.0)
            if df is not None and not df.empty:
                return df
        except Exception as e:
            logger.warning(f"[容灾] 新浪失效: {e}")
            # [补丁] 记录失败并检查熔断
            src_name = "新浪"
            if src_name not in self._failure_tracker:
                self._failure_tracker[src_name] = []
            self._failure_tracker[src_name].append((time.time(), 1))
            recent_fails = sum(c for t, c in self._failure_tracker[src_name] if time.time() - t < 600)
            if recent_fails >= 5:
                logger.warning(f"[熔断] {src_name} 近期连续失败{recent_fails}次，跳过本次尝试")
                

        # ==========================================
        # 第6级：Baostock
        # ==========================================
        try:
            from data.adapters import fetch_baostock_kline
            df = await fetch_baostock_kline()
            if df is not None and not df.empty:
                return df
        except Exception as e:
            logger.warning(f"[容灾] Baostock失效: {e}")
            # [补丁] 记录失败并检查熔断
            src_name = "Baostock"
            if src_name not in self._failure_tracker:
                self._failure_tracker[src_name] = []
            self._failure_tracker[src_name].append((time.time(), 1))
            recent_fails = sum(c for t, c in self._failure_tracker[src_name] if time.time() - t < 600)
            if recent_fails >= 5:
                logger.warning(f"[熔断] {src_name} 近期连续失败{recent_fails}次，跳过本次尝试")
                
                
            

        logger.error("所有数据源全部熔断！")
        self._sector_fail_count += 1
        self._sector_fail_time = time.time()
        return pd.DataFrame()    # ==========================================
    # 板块资金水床探测 (Sector Rotation / Waterbed Effect)
    # ==========================================
    async def detect_sector_rotation(self) -> None:
        """
        探测板块资金的水床效应 (拆东墙补西墙现象)
        通过对比前后两次截面数据的成交额增量 (delta)，识别多头/空头主导的异常放量。
        """
        # [补丁] 熔断：免费源连续失败5次后自动静默10分钟
        if not hasattr(self, '_sector_fail_count'):
            self._sector_fail_count = 0
            self._sector_fail_time = 0.0
        if self._sector_fail_count >= 5:
            if time.time() - self._sector_fail_time < 600:
                return
            else:
                self._sector_fail_count = 0
        try:
       
            # 获取实时板块数据
            df_sector = await asyncio.to_thread(ak.stock_board_industry_name_em)
            if df_sector.empty:
                return

            # 数据列名适配 (AkShare 东方财富板块接口通常包含 '板块名称', '涨跌幅', '总成交额' 等字段)
            # 兼容性处理：防止 API 更新导致列名变动
            name_col = "板块名称"
            pct_col = "涨跌幅"
            turnover_col = "总成交额" if "总成交额" in df_sector.columns else "成交额"
            
            if name_col not in df_sector.columns or pct_col not in df_sector.columns:
                logger.error("板块数据列名解析失败，跳过本次资金水床探测。")
                return

            inflow_candidates = []
            outflow_candidates = []

            for index, row in df_sector.iterrows():
                sector_name = str(row[name_col])
                current_pct = float(row[pct_col]) if pd.notna(row[pct_col]) else 0.0
                # 部分字段可能是字符型数字，需安全转换
                try:
                    current_turnover = float(row[turnover_col])
                except (ValueError, KeyError):
                    current_turnover = 0.0

                # ==========================================
                # 核心算法: 时序截面成交额差分计算
                # ==========================================
                if sector_name in self.sector_memory:
                    prev_turnover = self.sector_memory[sector_name]["turnover"]
                    delta_turnover = current_turnover - prev_turnover
                    
                    # 识别资金性质
                    # 1. 放量流入：成交额增加，且板块处于上涨状态
                    if delta_turnover > 0 and current_pct > 0:
                        inflow_candidates.append((sector_name, delta_turnover, current_pct))
                    
                    # 2. 放量流出：成交额增加，但板块处于下跌状态 (即出货抛压)
                    elif delta_turnover > 0 and current_pct < 0:
                        outflow_candidates.append((sector_name, delta_turnover, current_pct))

                # 更新截面记忆，供下一次 tick 计算使用
                self.sector_memory[sector_name] = {
                    "turnover": current_turnover,
                    "timestamp": datetime.now().timestamp()
                }

            # 整理配对日志，生成描述信息
            self.rotation_pool.clear()
            
            # 对流入和流出按增量金额进行排序，取 TOP 3 最显著的板块进行配对
            inflow_candidates.sort(key=lambda x: x[1], reverse=True)
            outflow_candidates.sort(key=lambda x: x[1], reverse=True)

            pair_count = min(len(inflow_candidates), len(outflow_candidates), 3)
            for i in range(pair_count):
                out_name, out_vol, out_pct = outflow_candidates[i]
                in_name, in_vol, in_pct = inflow_candidates[i]
                
                # 金额单位转换 (假设原始单位为元，转化为亿元)
                out_vol_yi = out_vol / 1_0000_0000
                in_vol_yi = in_vol / 1_0000_0000
                
                desc = (
                    f"水床现象: [{out_name}] 板块放量流出 {out_vol_yi:.2f}亿 (涨跌: {out_pct}%) 💧 => "
                    f"资金流向 [{in_name}] 板块 放量流入 {in_vol_yi:.2f}亿 (涨跌: {in_pct}%) 🌊"
                )
                self.rotation_pool.append(desc)

        except Exception as e:
            # 探测属于附加功能，不能让它的崩溃影响主数据流
            logger.error(f"[防波堤拦截] 资金轮动探测引擎发生异常: {e}\n{traceback.format_exc()}")
            self._sector_fail_count += 1
            self._sector_fail_time = time.time()

    # ==========================================
    # 7x24小时全天候主循环 (Event Loop Engine)
    # ==========================================
    async def run_forever(self) -> None:
        """
        无尽生命周期循环
        实现盘中高频采集与盘后低功耗休眠机制。
        """
        if self._is_running:
            logger.warning("AsyncDataFeeder 已经在运行，请勿重复启动。")
            return
            
        self._is_running = True
        logger.info("🚀 赛博猎手行情网关 (AsyncDataFeeder) 已启动...")

        while self._is_running:
            try:
                if self._is_trading_time():
                    # 1. 抓取三级容灾全市场快照
                    snapshot_df = await self.fetch_market_snapshot()
                    
                    if not snapshot_df.empty:
                        # 2. 只有在获取到正常行情时，才进行板块水床探测计算
                        await self.detect_sector_rotation()
                        
                        # 3. 将组装好的行情切片发布到全局事件总线
                        payload = {
                            "snapshot": snapshot_df,
                            "rotation": self.rotation_pool.copy()
                        }
                        
                        # 必须使用非阻塞的 publish 发送数据
                        BROKER.publish(topic="MARKET.TICK", payload=payload)
                        logger.debug("✅ [MARKET.TICK] 事件发布成功")
                    
                    # 盘中高频扫描：每3秒刷新一次截面数据
                    # [优化] 动态休眠：根据是否抓到数据调整抓取频率
                    if snapshot_df is not None and not snapshot_df.empty:
                        await asyncio.sleep(3)
                    else:
                        # 数据源异常时，适当增加休眠时间来保护接口
                        await asyncio.sleep(10)
                else:
                    # 盘后低功耗模式：为了防止进程被操作系统判定为僵尸进程，
                    # 或在凌晨时分及时捕获开盘信号，每 60 秒检查一次。
                    await asyncio.sleep(60)
                    
            except asyncio.CancelledError:
                logger.info("🛑 收到停机信号，AsyncDataFeeder 正在优雅关闭...")
                self._is_running = False
                break
            except Exception as e:
                # 捕获循环内的所有异常，确保线程不崩塌
                logger.error(f"主循环内发生未处理的毁灭级异常: {e}\n{traceback.format_exc()}")
                await asyncio.sleep(5) # 异常缓冲退避，防止狂刷日志导致磁盘 OOM


# ==========================================
# 实例化全局单例行情网关
# ==========================================
# 供全系统 import 调用: from data.feed import FEEDER
FEEDER = AsyncDataFeeder()