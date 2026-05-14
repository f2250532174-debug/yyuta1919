# -*- coding: utf-8 -*-
"""
CyberHunter (赛博猎手) 工业级A股量化交易系统
核心模块: quant/math_engine.py
模块功能: 全局数理逻辑引擎 (Leviathan Math Engine - "利维坦"数理巨兽)
量化工程总监备注: 
在华尔街和A股的博弈场中，原始的量价数据充满了“噪音”、“肥尾 (Fat Tails)”与“微观结构骗局”。
利维坦引擎的使命是剥离Beta，提取纯粹的Alpha。我们通过 MAD 去除游资制造的极端妖股污染，
通过 R/S 分析提取非线性分形特征 (Hurst)，最后将多因子合成，映射为符合统计学正态分布的高维概率平面。
在此层之下，皆为算术；在此层之上，方称量化。
"""

import logging
import numpy as np
import pandas as pd
import scipy.stats as stats
from typing import Dict, Any, List
from core.config import CONFIG as GLOBAL_CONFIG
logger = logging.getLogger("CyberHunter.MathEngine")
logger.setLevel(logging.INFO)


class LeviathanMathEngine:
    """
    利维坦数理引擎 (LeviathanMathEngine)
    A股横截面多因子策略 (Cross-Sectional Multi-Factor Strategy) 的核心算力中枢。
    """

    def __init__(self):
        # 引擎冷启动预热标识
        logger.info("📐 Leviathan 数理引擎完成挂载，统计学武库已激活。")

    # ==========================================
    # 功能1：工业级截面去极值 (Winsorization)
    # ==========================================
    def winsorize_mad(self, series: pd.Series, n: float = 3.0) -> pd.Series:
        """
        中位数绝对偏差 (MAD) 去极值法
        
        华尔街黑话解析:
        传统的 3-Sigma 去极值法建立在数据呈标准正态分布的假设上，但这在A股是个笑话。
        A股具有极强的“左偏肥尾”特征（动辄千股跌停/妖股连板）。
        MAD (Median Absolute Deviation) 对异常值极其鲁棒。它使用中位数而非均值，
        有效抵御了单只股票一天内翻倍或归零对整个横截面统计矩阵的污染。
        """
        # 如果传入空序列，直接返回
        if series.empty:
            return series

        # 计算截面中位数
        median = series.median()
        
        # 计算每个样本到中位数的绝对偏差，并求这些偏差的中位数
        mad = (series - median).abs().median()
        
        # 【防御性编程】处理 MAD 为 0 的极端黑天鹅场景
        # 当超过 50% 的股票停牌或者一字板涨跌停且数值完全一致时，MAD 会塌陷为 0。
        # 此时如果继续缩尾，会抹杀所有因子的离散性，直接退化回原数据即可。
        if mad == 0.0:
            logger.debug("MAD 去极值触发边界条件: 绝对偏差中位数为0，回退至原始分布。")
            return series
            
        # 根据常数 1.4826 将 MAD 映射回近似正态分布的标准差当量
        # 设定上下边界 (通常取 n=3.0 或 3.14)
        upper_limit = median + n * 1.4826 * mad
        lower_limit = median - n * 1.4826 * mad
        
        # 将超出边界的异端数据强行钳制在边界上
        return series.clip(lower=lower_limit, upper=upper_limit)

    # ==========================================
    # 功能2：非线性分形几何学 - 赫斯特指数 (Hurst Exponent)
    # ==========================================
    def compute_hurst(self, price_list: List[float]) -> float:
        """
        使用重标极差分析法 (R/S Analysis) 估算赫斯特指数。
        
        华尔街黑话解析:
        金融市场并非随机游走 (Random Walk)。Hurst 指数是测度时间序列“长期记忆性”的终极武器。
        - H = 0.5: 纯粹的布朗运动，明天涨跌抛硬币决定。
        - H < 0.5: 均值回归特征显著，适合做网格交易或逆向剥头皮 (Scalping)。
        - H > 0.5: 动量效应/趋势延续，主升浪特征。H 越大，单边趋势越强。
        """
        prices = np.array(price_list)
        if len(prices) < 20:
            # 样本过少，统计学意义丧失，回退至无头苍蝇状态 (0.5)
            return 0.5

        # 1. 将绝对价格序列转化为对数收益率序列 (Log Returns)
        # 对数收益率具有时间可加性，是连续复合复利的真实体现。
        returns = np.diff(np.log(prices))
        
        max_lag = min(len(returns) // 2, 20)
        lags = np.arange(2, max_lag + 1)
        
        rs_values = []
        valid_lags = []

        for lag in lags:
            # 将收益率序列划分为长度为 lag 的非重叠连续切片
            num_chunks = len(returns) // lag
            if num_chunks == 0:
                continue
                
            chunked_returns = returns[:num_chunks * lag].reshape((num_chunks, lag))
            
            # 均值回归减去均值 (Mean subtraction)
            mean_adj_returns = chunked_returns - np.mean(chunked_returns, axis=1, keepdims=True)
            
            # 计算累积离差 (Cumulative deviate series)
            cumulative_deviates = np.cumsum(mean_adj_returns, axis=1)
            
            # 计算极差 R (Range) = 累积离差的最高峰减去最低谷
            r_array = np.max(cumulative_deviates, axis=1) - np.min(cumulative_deviates, axis=1)
            
            # 计算标准差 S (Standard deviation)
            s_array = np.std(chunked_returns, axis=1)
            
            # 过滤掉 S=0 的切片（例如连板一字涨停，波动率为0）
            valid_mask = s_array > 1e-8
            if not np.any(valid_mask):
                continue
                
            rs_ratio = np.mean(r_array[valid_mask] / s_array[valid_mask])
            if rs_ratio > 0:
                rs_values.append(rs_ratio)
                valid_lags.append(lag)

        if len(valid_lags) < 3:
            return 0.5
            
        # 对 log(Lag) 和 log(R/S) 进行普通最小二乘法 (OLS) 线性回归
        # 拟合直线的斜率 (Slope) 便是大名鼎鼎的 Hurst 指数
        poly = np.polyfit(np.log(valid_lags), np.log(rs_values), 1)
        hurst_slope = poly[0]
        
        # 强制界定在纯数学意义的 [0.0, 1.0] 范围内
        return float(np.clip(hurst_slope, 0.0, 1.0))

    # ==========================================
    # 功能3：微观结构降级提取 - 伪订单流失衡 (OFI)
    # ==========================================
    def compute_ofi(self, row: pd.Series) -> float:
        """
        利用日线 K 线推演盘口微观力量的 O.F.I (Order Flow Imbalance)
        
        华尔街黑话解析:
        真实 OFI 需要 L2 逐笔委托簿数据支持，但在日频低功耗模式下，我们必须进行“降维打击”。
        算法原理：K线的上影线是空军阵地，下影线是多军阵地。
        通过计算收盘价在全天振幅中的“重心位置”，剥离出多空双方的真实控盘力度，
        再乘以对数成交量（动能杠杆），我们就能窥探出那根 K 线内部，大资金建仓或出货的微观脚印。
        """
        try:
            # 安全提取基础行情要素
            close_p = float(row.get("close", 0.0))
            high_p = float(row.get("high", close_p))
            low_p = float(row.get("low", close_p))
            # 成交量，若缺失则尝试使用成交额
            vol = float(row.get("volume", row.get("amount", 0.0)))
            
            # 全天振幅
            amplitude = high_p - low_p
            
            # 如果振幅为 0 (如停牌、一字涨跌停且死板不动)，判定多空休战或力量绝对一边倒
            if amplitude <= 1e-6:
                # 若涨跌幅 > 0 说明是一字涨停，直接给予满分多头溢价；否则视作死水或跌停
                pct_change = float(row.get("pct_change", 0.0))
                return 1.0 * np.log1p(vol) if pct_change > 0 else -1.0 * np.log1p(vol)
                
            # 计算价格重心位置 (区间 [0, 1])
            # 1 表示光头阳线收在最高点，0 表示光脚阴线收在最低点
            price_position = (close_p - low_p) / amplitude
            
            # 将重心映射为买卖压力权重 [-1, 1]
            # > 0.5 表示多头主导 (买压)，< 0.5 表示空头主导 (卖压)
            pressure_weight = (price_position - 0.5) * 2.0
            
            # OFI = 压力权重 * ln(1 + 成交量)
            # 使用 log1p 平滑天文数字级别的成交量差异，防止大票畸变
            ofi_value = pressure_weight * np.log1p(vol)
            
            return float(ofi_value)
            
        except Exception as e:
            logger.debug(f"OFI 计算发生数学规避错位，回退至中性 0.0: {e}")
            return 0.0

    # ==========================================
    # 功能4：主力横截面炼金流水线 (Cross-Sectional Processing)
    # ==========================================
    def process_market_matrix(self, df: pd.DataFrame, gene: Dict[str, float]) -> pd.DataFrame:
        """
        四因子正交截面打分主流水线
        
        华尔街黑话解析:
        Alpha 是我们在泥潭中淘出的金砂，Beta 只是市场的风。
        我们要对整个A股市场的几千只标的在同一时间切片（截面）上进行无情地审判。
        步骤：因子暴露计算 -> 异常值清洗 -> 高斯标准化 -> 权重合成 -> 绝对置信度映射。
        最终返回的是每个猎物被我们猎杀的概率评分。
        """
        # 防御机制：空船不渡
        if df.empty:
            return df
            
        matrix = df.copy()
        
        # 提取基因库中的权重配置 (默认为均衡等权，以防传入空配置)
        w_alpha = gene.get("alpha", 0.25)
        w_mom   = gene.get("mom", 0.25)
        w_liq   = gene.get("liq", 0.25)
        w_ofi   = gene.get("ofi", 0.25)
        
            # 安全读取数据列，缺失则补 0 或补 1 (避免除以 0)
            # 安全读取数据列，自动适配清洗后的中文列名或测试用的英文列名
            # 安全读取数据列，自动适配中英文列名，强制转为 Series 避免 float 崩溃
        def safe_get(col_cn, col_en, default):
            raw = matrix.get(col_cn, matrix.get(col_en, default))
            if isinstance(raw, (float, int)):
                raw = pd.Series(raw, index=matrix.index)
            return pd.to_numeric(raw, errors="coerce").fillna(default)

        ret = safe_get("涨跌幅", "pct_change", 0.0)
        vol_ratio = safe_get("量比", "volume_ratio", 1.0)
        turnover = safe_get("换手率", "turnover", 0.0)
        high = safe_get("最高", "high", 1.0)
        low = safe_get("最低", "low", 1.0)
        close_px = safe_get("收盘", "close", 1.0)
    
        # ----------------------------------------
        # 步骤 A: 构建底层四因子系统 (Factor Construction)
        # ----------------------------------------
        
        # 1. 纯净 Alpha 因子 (剥离大盘系统性 Beta)
        market_median_return = ret.median()
        factor_alpha = ret - market_median_return
        
        # 2. 风险调整后动量因子 (Momentum)
        # 用绝对收益除以全天振幅。赚同样的钱，振幅越小的股票主力控盘越稳，夏普比越高。
        amplitude = np.abs(high - low) / low
        # 防止除以零，人为加个平滑项 epsilon = 1e-4
        factor_mom = ret / (amplitude + 1e-4)
        
        # 3. 流动性共振因子 (Liquidity)
        # 量比代表当前突发流入速度，换手率代表筹码整体活跃度。两者乘积是资金攻击的号角。
        factor_liq = vol_ratio * np.log1p(turnover)
        
        # 4. 微观订单流失衡因子 (OFI)
        # 按行切片运算
        factor_ofi = matrix.apply(self.compute_ofi, axis=1)

        # ----------------------------------------
        # 步骤 B: 截面标准化处理 (Z-Score Standardization)
        # ----------------------------------------
        def standardize(s: pd.Series) -> pd.Series:
            """闭包：执行 MAD 去极值 + Z-Score 零均值标准化"""
            s_clean = self.winsorize_mad(s, n=3.0)
            std_val = s_clean.std()
            if std_val == 0 or pd.isna(std_val):
                return pd.Series(0.0, index=s.index)
            return (s_clean - s_clean.mean()) / std_val

        z_alpha = standardize(factor_alpha)
        z_mom   = standardize(factor_mom)
        z_liq   = standardize(factor_liq)
        z_ofi   = standardize(factor_ofi)

        # ----------------------------------------
        # 步骤 C: 多因子基因加权合成 (Multi-Factor Synthesis)
        # ----------------------------------------
        # Z_Total = w1*Z1 + w2*Z2 + w3*Z3 + w4*Z4
        z_total = (z_alpha * w_alpha) + (z_mom * w_mom) + (z_liq * w_liq) + (z_ofi * w_ofi)
        
        # 将各独立因子的 Z-Score 暴露度存入矩阵，供数据库风控快照记录
        matrix["alpha_z"] = z_alpha
        matrix["mom_z"]   = z_mom
        matrix["liq_z"]   = z_liq
        matrix["ofi_z"]   = z_ofi
        matrix["z_total"] = z_total
        matrix["score"] = stats.norm.cdf(z_total)

        # ----------------------------------------
        # 步骤 D: 累计分布映射 (CDF Probability Mapping)
        # ----------------------------------------
        # 数学之美：将无边界的 Z-Score (通常在 -3 到 +3 之间) 
        # 强行扭曲映射到 [0, 1] 的置信度空间中，使其具有统计概率意义。
        # 0.99 代表击败了全市场 99% 的标的。
        matrix["score"] = stats.norm.cdf(z_total)
        
        try:
            return matrix
        except Exception as e:
            logger.error(f"process_market_matrix 发生致命异常: {e}")
            return df

    # ==========================================
    # 审计与评级 (Audit & Rating)
    # ==========================================
    def get_rating_label_series(self, scores: pd.Series) -> pd.Series:
        def map_func(score):
            if score >= 0.95: return "S级 极值异动"
            elif score >= 0.85: return "A级 强势领涨"
            elif score >= 0.60: return "B级 温和跟涨"
            elif score >= 0.40: return "C级 随波逐流"
            else: return "D级 绝对弱势"
        return scores.apply(map_func)
    def get_rating_label(self, score: float) -> str:
        """
        基于非线性置信度的评级转换映射器
        将冷冰冰的概率值转译为操盘手可以秒懂的战斗指令。
        """
        if score >= 0.95:
            return "S级 极值异动"   # 百里挑一的绝对龙头
        elif score >= 0.85:
            return "A级 强势领涨"   # 右侧确认，主升起爆
        elif score >= 0.60:
            return "B级 温和跟涨"   # 顺风车，配置底仓
        elif score >= 0.40:
            return "C级 随波逐流"   # 垃圾时间，建议空仓观望
        else:
            return "D级 绝对弱势"   # 资金夺路而逃，空头绞肉机

    def calculate_rank_ic(self, factor_scores: pd.Series, forward_returns: pd.Series) -> float:
        """
        Rank Information Coefficient (秩信息系数审计)
        
        华尔街黑话解析:
        Alpha 因子是有半衰期 (Alpha Decay) 的！曾经的神级策略过几个月就会被机器套利者填平。
        Rank IC 用于盘后复盘：我们计算前一日给出的横截面打分排名，与实际第二天真实收益率排名的
        Spearman 斯皮尔曼秩相关系数。
        IC > 0.05 就算有效因子，IC > 0.1 堪称提款机，如果 IC 为负，说明我们的信号是强反指。
        """
        # 对齐索引，剔除含 NaN 的坏点数据
        aligned = pd.concat([factor_scores, forward_returns], axis=1).dropna()
        if len(aligned) < 10:
            return 0.0
            
        # 计算斯皮尔曼非参数相关系数
        ic, p_value = stats.spearmanr(aligned.iloc[:, 0], aligned.iloc[:, 1])
        
        # 容错处理：若方差为0导致计算出 NaN，返回 0.0
        return float(ic) if not np.isnan(ic) else 0.0


# ==========================================
# 实例化全局单例数理引擎
# ==========================================
# 供投研AI与核心交易组件 import 调用: from quant.math_engine import QUANT_ENGINE
QUANT_ENGINE = LeviathanMathEngine()