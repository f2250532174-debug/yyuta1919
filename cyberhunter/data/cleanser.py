# -*- coding: utf-8 -*-
"""
CyberHunter (赛博猎手) 工业级A股量化交易系统
核心基建: data/cleanser.py
模块功能: 数据清洗与标准化消毒舱 (Data Cleanser & Standardization)
专家备注:
这是拦截 GIGO (Garbage In, Garbage Out) 的第一道物理防线。
任何从外部接口 (如 AkShare, 巨潮, 交易所网关) 流入的数据，都必须在此剥离毒性因子
（如ST股、停牌股、空值列），并将类型强制向系统内标转化对齐，确保 MathEngine 绝对安全。
"""

import logging
import pandas as pd
import numpy as np
from core.config import CONFIG as GLOBAL_CONFIG
from typing import Optional, Dict, Any

logger = logging.getLogger("CyberHunter.DataCleanser")
logger.setLevel(logging.INFO)

class DataCleanser:
    """
    数据清洗专家类
    负责全域数据的格式对齐、脏数据过滤、A股特有盘口修复与内存极客优化。
    """

    def __init__(self):
        # 核心防线：标准列名双向映射字典
        # 将各路杂乱无章的中文接口字段映射为统一的英文域
        self.FORWARD_MAPPING = {
            "代码": "code",
            "名称": "name",
            "最新价": "close",
            "涨跌幅": "pct_change",
            "成交额": "amount",
            "量比": "volume_ratio",
            "换手率": "turnover"
        }
        # 逆向映射字典：在清洗逻辑执行完毕后，恢复为原汁原味的中文列名，
        # 以保障对历史老旧 MathEngine 和上层策略规则引擎的绝对兼容。
        self.REVERSE_MAPPING = {v: k for k, v in self.FORWARD_MAPPING.items()}

    # ==========================================
    # 功能1：市场快照清洗与对齐 (Snapshot Alignment)
    # ==========================================
    def align_market_snapshot(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        全市场横截面数据清洗
        执行垃圾标的剔除、死水标的剔除、特征补齐与内存降级。
        """
        if df is None or df.empty:
            return pd.DataFrame()

        # [步骤 1]: 字段英文映射标准化 (隔离底层数据源的变动风险)
        df_clean = df.rename(columns=self.FORWARD_MAPPING)

        # [步骤 2]: 过滤垃圾标的 (Garbage Stock Filtering)
        # 2.1 剔除名称中带有 'ST'、'*ST'、'退' 的股票（高退市风险/流动性枯竭风险）
        if "name" in df_clean.columns:
            # 使用 na=False 防止因缺失值导致 bool 索引报错
            df_clean = df_clean[~df_clean["name"].str.contains("ST|退", na=False, regex=True)]
        
        # 2.2 剔除北交所 (代码以 8 或 4 开头) 与科创板 (代码以 688 开头)
        # 解释：北交所与科创板的涨跌幅限制为 30% 和 20%，若混入主板 10% 基因池会导致数理统计分布严重偏态。
        if "code" in df_clean.columns:
            df_clean["code"] = df_clean["code"].astype(str).str.zfill(6) # 强制补齐6位
            df_clean = df_clean[~df_clean["code"].str.startswith(("8", "4", "688"))]

        # [步骤 3]: 过滤死水标的 (Dead Water Filtering)
        # 剔除最新价为0或成交额为0的股票 (说明该股今日停牌，或者是一字跌停全天无成交)
        if "close" in df_clean.columns and "amount" in df_clean.columns:
            df_clean["close"] = pd.to_numeric(df_clean["close"], errors="coerce").fillna(0.0)
            df_clean["amount"] = pd.to_numeric(df_clean["amount"], errors="coerce").fillna(0.0)
            df_clean = df_clean[(df_clean["close"] > 0.0) & (df_clean["amount"] > 0.0)]

        # [步骤 4]: 反向映射回中文列名 (保证上下游解耦与兼容)
        df_clean = df_clean.rename(columns=self.REVERSE_MAPPING)

        # [步骤 5: 终极防线]: 强制补齐缺失字段
        # 这是消灭下游因子挖掘产生 KeyError 和 NaN 传播的关键屏障。
        mandatory_fields = {
            "最新价": 0.0,
            "涨跌幅": 0.0,
            "成交额": 0.0,
            "换手率": 0.0,
            "量比": 1.0  # 量比默认 1.0 表示成交速率处于历史平均常态，无异常放缩量
        }
        
        for col, default_val in mandatory_fields.items():
            if col not in df_clean.columns:
                logger.debug(f"[防线触发] 发现缺失核心因子列 '{col}'，已强行熔断并注入安全默认值 {default_val}")
                df_clean[col] = default_val
            else:
                # 二次消杀：确保所有核心因子列均不包含 NaN 和 inf
                df_clean[col] = pd.to_numeric(df_clean[col], errors="coerce").fillna(default_val)
                df_clean[col] = df_clean[col].replace([np.inf, -np.inf], default_val)

            # [步骤 5.5]: 极值缩尾去极值 (Winsorization)
            # 激活 config.py 中定义的上下限分位数，切除极端妖股数据的污染
            try:
                limits = GLOBAL_CONFIG.WINSORIZE_LIMITS
                factor_cols = ["涨跌幅", "换手率", "量比"]
                for col in factor_cols:
                    if col in df_clean.columns:
                        lower_bound = df_clean[col].quantile(limits[0])
                        upper_bound = df_clean[col].quantile(limits[1])
                        df_clean[col] = df_clean[col].clip(lower=lower_bound, upper=upper_bound)
            except Exception as e:
                logger.warning(f"极值缩尾处理异常，已跳过，原因: {e}")
            # [步骤 6]: 内存与性能优化 (Memory & CPU Cache Optimization)
            # 量化矩阵计算中，Float64 相比 Float32 不仅多占用 50% 内存，还会导致 CPU L3 Cache 命中率下降。
            # A股的金额和比例精度完全不需要用到 Float64。
            numeric_cols = df_clean.select_dtypes(include=['float64', 'int64', 'float32', 'int32']).columns
            if not numeric_cols.empty:
                df_clean[numeric_cols] = df_clean[numeric_cols].astype('float32')

        return df_clean.copy()

    # ==========================================
    # 功能2：L2 高频微观盘口清洗 (Micro-structure Tick Sanitization)
    # ==========================================
    def sanitize_l2_tick(self, raw_tick: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """
        L2 快照数据深度清洗与逻辑自洽性校验。
        防范异常盘口数据导致高频因子 (如 OFI, VPIN) 计算抛出异常。
        """
        if not raw_tick:
            return None
            
        # 安全读取买卖一档价格，默认 0.0 防止 KeyError
        bid_price_1 = float(raw_tick.get("bid_price_1", 0.0))
        ask_price_1 = float(raw_tick.get("ask_price_1", 0.0))

        # 【A股特色防线】 涨跌停盘口修复
        # 为什么要做这一步？
        # 在A股，当股票被庞大买单封死涨停时，上方已经没有卖单挂出。
        # 此时各大行情提供商 (甚至交易所快照) 通常会将 卖一价 (ask_price_1) 和 卖一量 置为 0.0。
        # 但在微观结构学中，计算中间价 (Mid-Price = (Bid+Ask)/2) 时，如果 Ask 为 0，中间价会发生恐怖的腰斩错觉！
        # 修复逻辑：人为伪造一个卖一价 = 涨停买一价 + 0.01（A股最小变动价位）。
        
        # 1. 涨停修复
        if ask_price_1 == 0.0 and bid_price_1 > 0.0:
            raw_tick["ask_price_1"] = round(bid_price_1 + 0.01, 2)
            ask_price_1 = raw_tick["ask_price_1"]
            raw_tick["is_limit_up_sanitized"] = True  # 植入清洗标记供下游审计
            
        # 2. 跌停修复 (同理，买盘枯竭)
        if bid_price_1 == 0.0 and ask_price_1 > 0.0:
            # 确保减去后价格不小于最小变动单位
            raw_tick["bid_price_1"] = max(0.01, round(ask_price_1 - 0.01, 2))
            bid_price_1 = raw_tick["bid_price_1"]
            raw_tick["is_limit_down_sanitized"] = True

        # 【拦截脏数据】 买卖价倒挂拦截
        # 解释：在连续竞价正常交易期间，买一价（有人愿意出的最高价）绝不可能大于或等于卖一价（有人愿意卖的最低价）。
        # 如果 bid >= ask，说明发生了一次未撮合的幽灵穿透现象，这绝对是交易所行情传输错位或是UDP包乱序造成的脏数据。
        # 坚决丢弃此类 Tick，宁缺毋滥。
        if bid_price_1 >= ask_price_1 and bid_price_1 > 0.0 and ask_price_1 > 0.0:
            logger.debug(f"[核爆级脏数据拦截] 盘口发生倒挂! Bid_1({bid_price_1}) >= Ask_1({ask_price_1})，无情丢弃。")
            return None

        # 转换为安全的 float 类型并返回
        raw_tick["bid_price_1"] = bid_price_1
        raw_tick["ask_price_1"] = ask_price_1

        return raw_tick


# ==========================================
# 实例化全局单例数据清洗专家
# ==========================================
# 供全系统 import 调用: from data.cleanser import CLEANSER
CLEANSER = DataCleanser()