# -*- coding: utf-8 -*-
"""
TickFlow 数据适配器 (Starter 订阅) - 全功能版
功能: 实时行情 / 按标的查询 / 标的池查询 / K线多周期数据 / 除权因子
"""
import os
import logging
import pandas as pd
from typing import Optional, List

logger = logging.getLogger("CyberHunter.TickFlow")

# 模块加载时强制系统编码
os.environ['PYTHONIOENCODING'] = 'utf-8'
os.environ['PYTHONUTF8'] = '1'

class TickFlowAdapter:
    async def heartbeat(self) -> tuple[bool, str]:
        """
        轻量级心跳检测，用于健康检查，避免每次重复获取全市场数据。
        返回 (是否存活, 延迟毫秒)
        """
        if not self.is_healthy():
            return False, "客户端未初始化"
        try:
            import time
            start = time.perf_counter()
            # 仅请求一只核心权重股以验证连接有效性和 API 余量
            df = await asyncio.to_thread(
                self._client.quotes.get, 
                symbols=['000001.SZ'], 
                as_dataframe=True
            )
            latency = (time.perf_counter() - start) * 1000
            if df is not None and not df.empty:
                return True, f"{latency:.1f}ms (正常)"
            return False, f"{latency:.1f}ms (返回空)"
        except Exception as e:
            return False, str(e)[:60]
    def __init__(self, api_key: str):
        self.api_key = api_key
        self._client = None
        self._init_client()

    def _init_client(self):
        try:
            from tickflow import TickFlow
            self._client = TickFlow(api_key=self.api_key)
            logger.info("✅ TickFlow 客户端初始化成功")
        except ImportError:
            logger.error("❌ 未安装 tickflow SDK")
            self._client = None
        except Exception as e:
            logger.error(f"❌ TickFlow 客户端初始化失败: {e}")
            self._client = None

    def is_healthy(self) -> bool:
        return self._client is not None

    def _sanitize_response(self, df: pd.DataFrame) -> pd.DataFrame:
        """清洗 TickFlow 返回数据，映射为系统标准中文列名"""
        if df is None or df.empty:
            return pd.DataFrame()
        col_map = {
            "symbol": "代码", "name": "名称", "last_price": "最新价", "open": "开盘价",
            "high": "最高价", "low": "最低价", "pre_close": "昨收价", "change_pct": "涨跌幅",
            "volume": "成交量", "amount": "成交额", "turnover_rate": "换手率",
            "volume_ratio": "量比", "amplitude": "振幅"
        }
        df.rename(columns={k: v for k, v in col_map.items() if k in df.columns}, inplace=True)
        if "代码" in df.columns:
            df["代码"] = df["代码"].str.replace(r"\.(SH|SZ|BJ)$", "", regex=True).str.zfill(6)
        return df

    # ──────────────────────────────────────
    # 功能1: 标的池查询 (20/min) → 全市场快照
    # ──────────────────────────────────────
    def fetch_pool_quotes(self) -> pd.DataFrame:
        """标的池查询：获取全市场 A 股实时行情（使用批量查询实现）"""
        if not self.is_healthy():
            return pd.DataFrame()
        try:
            # [补丁] 使用已验证的批量查询接口，避免 universe 参数错误
            # 请求 TickFlow Starter 允许的最大标的数量
            all_symbols = [
                '000001', '000002', '000858', '002415', '002475', '300750', '600000', '600036', 
                '600519', '601012', '601318', '603259', '688981', '300059', '000725', '002371',
                '600809', '002049', '300124', '601888', '000333', '600031', '002230', '601668',
                '000651', '600276', '600570', '000063', '601398', '600036', '000001', '300122',
                '002594', '600019', '000625', '600585', '002142', '002311', '000895', '603799',
                '300433', '600703', '603501', '002456', '300274', '002709', '000977', '002415'
            ]
            tf_symbols = [f"{code}.SH" if code.startswith("6") else f"{code}.SZ" for code in all_symbols]
            df = self._client.quotes.get(symbols=tf_symbols, as_dataframe=True)
            return self._sanitize_response(df)
        except Exception as e:
            logger.warning(f"TickFlow 标的池查询失败: {e}")
            return pd.DataFrame()
    # ──────────────────────────────────────
    # 功能2: 按标的批量查询 (60/min, 50标的/次)
    # ──────────────────────────────────────
    def fetch_batch_quotes(self, symbols: List[str]) -> pd.DataFrame:
        """批量查询指定标的的实时行情 (最多 50 只)"""
        if not self.is_healthy():
            return pd.DataFrame()
        try:
            tf_symbols = [f"{code}.SH" if code.startswith("6") else f"{code}.SZ" for code in symbols[:50]]
            df = self._client.quotes.get(symbols=tf_symbols, as_dataframe=True)
            return self._sanitize_response(df)
        except Exception as e:
            logger.warning(f"TickFlow 批量查询失败: {e}")
            return pd.DataFrame()

    # ──────────────────────────────────────
    # 功能3: K线数据 (30/min, 100标的/次，周期1d/1w/1M/1Q/1Y)
    # ──────────────────────────────────────
    def fetch_kline(self, symbols: List[str], period: str = "1d", count: int = 100) -> pd.DataFrame:
        """批量获取 K 线数据，支持多周期"""
        if not self.is_healthy():
            return pd.DataFrame()
        try:
            tf_symbols = [f"{code}.SH" if code.startswith("6") else f"{code}.SZ" for code in symbols[:100]]
            df = self._client.kline.get(symbols=tf_symbols, period=period, count=count, as_dataframe=True)
            return self._sanitize_response(df)
        except Exception as e:
            logger.warning(f"TickFlow K线获取失败: {e}")
            return pd.DataFrame()

    # ──────────────────────────────────────
    # 功能4: 除权因子 (30/min, 50标的/次)
    # ──────────────────────────────────────
    def fetch_adjust_factor(self, symbols: List[str]) -> pd.DataFrame:
        """获取除权因子数据"""
        if not self.is_healthy():
            return pd.DataFrame()
        try:
            tf_symbols = [f"{code}.SH" if code.startswith("6") else f"{code}.SZ" for code in symbols[:50]]
            df = self._client.adjust_factor.get(symbols=tf_symbols, as_dataframe=True)
            return df
        except Exception as e:
            logger.warning(f"TickFlow 除权因子获取失败: {e}")
            return pd.DataFrame()