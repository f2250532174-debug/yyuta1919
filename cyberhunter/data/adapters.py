# -*- coding: utf-8 -*-
"""
CyberHunter (赛博猎手) 工业级A股量化交易系统
数据模块: data/adapters.py
模块功能: 多源数据适配层 (Multi-Source Data Adapters)
数据工程专家备注: 
第三方金融数据接口的字段命名往往各自为政（例如收盘价，Tushare叫PRICE，Baostock叫close）。
本适配器的核心使命是：屏蔽底层 API 的差异性，统一映射为系统标准的中文列名矩阵。
所有耗时的网络 I/O 均被强制推入异步线程池，以保障主事件循环（Event Loop）的极速流转。
"""

import asyncio
import logging
import pandas as pd

# 初始化模块独立日志
logger = logging.getLogger("CyberHunter.Adapters")
logger.setLevel(logging.INFO)


# ==========================================
# 【适配器 1】 Tushare Pro 实时行情接口
# ==========================================
async def fetch_tushare(token: str) -> pd.DataFrame:
    """
    通过 Tushare Pro 接口获取全市场实时快照数据。
    
    【核心防线 1】 异步隔离: 
    由于 Tushare 底层的 requests 是同步的，直接调用会卡死整个系统的所有协程。
    必须通过 asyncio.to_thread 包装。
    
    :param token: Tushare Pro 的 API 凭证
    :return: 格式化对齐后的 pandas DataFrame，若失败则返回空 DataFrame
    """
    def _sync_fetch() -> pd.DataFrame:
        try:
            # 局部导入，避免模块加载时如果未安装该库引发的全局崩溃
            import tushare as ts
            ts.set_token(token)
            pro = ts.pro_api()
            
            # 发起同步网络请求拉取实时数据
            df = pro.realtime_quote()
            
            if df is not None and not df.empty:
                # 【核心防线 2】 列名标准化映射
                # 将 Tushare 的大写英文字段，强制翻译为下游 MathEngine 和 Cleanser 可识别的中文标准域
                mapping = {
                    "NAME": "名称", 
                    "TS_CODE": "代码", 
                    "PRICE": "最新价", 
                    "PCT_CHANGE": "涨跌幅", 
                    "TURN_OVER": "换手率", 
                    "VOL_RATIO": "量比"
                }
                # 使用 inplace=True 就地修改，减少内存拷贝开销
                df.rename(columns=mapping, inplace=True)
                return df
                
            return pd.DataFrame()
            
        except Exception as e:
            # 静默拦截异常，绝不向上抛出导致系统崩溃，作为降级策略仅输出警告
            logger.warning(f"Tushare 数据拉取链路失效: {e}")
            return pd.DataFrame()

    # 将同步任务抛入系统默认的 ThreadPoolExecutor 中执行
    return await asyncio.to_thread(_sync_fetch)


# ==========================================
# 【适配器 2】 Baostock 历史日线数据 (降级保底容灾)
# ==========================================
async def fetch_baostock_kline() -> pd.DataFrame:
    """通过 Baostock 免费接口获取全市场当日 K 线数据（带自动重试）"""
    def _sync_fetch() -> pd.DataFrame:
        all_data = []
        for attempt in range(2):  # 最多尝试2次
            try:
                import baostock as bs
                bs.login()
                today = pd.Timestamp.now().strftime("%Y-%m-%d")
                rs_all = bs.query_all_stock(today)
                if rs_all.error_code != '0':
                    bs.logout()
                    continue
                stocks = rs_all.get_data()
                if stocks.empty:
                    bs.logout()
                    continue
                codes = stocks['code'].tolist()
                for code in codes[:100]:
                    if code.startswith(("6", "9")):
                        full_code = f"sh.{code}"
                    else:
                        full_code = f"sz.{code}"
                    try:
                        rs_k = bs.query_history_k_data_plus(
                            full_code,
                            "date,code,open,high,low,close,preclose,volume,amount,turn,pctChg",
                            start_date=today, end_date=today,
                            frequency="d", adjustflag="2"
                        )
                        if rs_k.error_code == '0':
                            data = rs_k.get_data()
                            if not data.empty:
                                all_data.append(data)
                    except Exception:
                        continue  # 单只股票失败不影响整体
                bs.logout()
                if all_data:
                    df = pd.concat(all_data, ignore_index=True)
                    mapping = {"code": "代码", "close": "最新价", "pctChg": "涨跌幅", "turn": "换手率", "volume": "成交量", "amount": "成交额"}
                    df.rename(columns=mapping, inplace=True)
                    df["涨跌幅"] = pd.to_numeric(df["涨跌幅"], errors="coerce")
                    df["量比"] = 1.0
                    return df
                return pd.DataFrame()
            except (OSError, Exception) as e:
                logger.warning(f"Baostock 第{attempt+1}次尝试失败: {e}")
                try:
                    import baostock as bs
                    bs.logout()
                except Exception:
                    pass
                if attempt == 0:
                    import time
                    time.sleep(1)  # 等待1秒后重试
        return pd.DataFrame()

    return await asyncio.to_thread(_sync_fetch)