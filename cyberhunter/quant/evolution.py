# -*- coding: utf-8 -*-
"""
CyberHunter (赛博猎手) 工业级A股量化交易系统
核心模块: quant/evolution.py
模块功能: 策略自我进化引擎 (Gene Arena - 基因竞技场)
进化专家备注: 
在量化的黑暗森林里，Alpha 衰减是不可逆的热力学第二定律。
本模块实现了达尔文式的“基因大逃杀”：每天收盘后，用未来的真实收益率对过往的因子权重进行无情审判。
只要挑战者（突变基因）能在 Rank IC (信息系数) 和胜率上击败现任冠军，
就会立刻触发“基因夺舍”，篡位成为第二天的实盘主宰。
"""

import json
import logging
import random
import numpy as np
import asyncio
import pandas as pd
from datetime import datetime
from typing import Dict, Any, Tuple

# 导入底层基建与依赖模块
from core.config import CONFIG as GLOBAL_CONFIG
from core.database import DB
from core.event_bus import BROKER
from quant.math_engine import QUANT_ENGINE
try:
    from oms.reporter import REPORTER
except ImportError:
    # 防御性降级，防止循环依赖
    class DummyReporter:
        async def push_report(self, title, content):
            logger.info(f"[降级报告] {title}: {content[:200]}")
    REPORTER = DummyReporter()

logger = logging.getLogger("CyberHunter.Evolution")
logger.setLevel(logging.INFO)

class GeneArena:
    """
    基因竞技场 (Gene Arena)
    系统的自我迭代枢纽，执行因子基因的评估、淘汰与突变。
    """

    def __init__(self):
        logger.info("🧬 CyberHunter 进化引擎 (GeneArena) 已上线，大逃杀机制就绪。")

    # ==========================================
    # 功能2：基因突变器 (Mutant Generator)
    # ==========================================
    def _generate_mutant(self, base_gene: Dict[str, float]) -> Dict[str, float]:
        """
        基于优胜者基因生成突变挑战者。
        正确读取嵌套的 weights 子字典，并在突变后保持相同的嵌套结构。
        """
        mutant = {}
        factors = ["alpha", "mom", "liq", "ofi"]
        
        # 1. 安全读取原有基因的权重子字典
        base_weights = base_gene.get("weights", {"alpha": 0.25, "mom": 0.25, "liq": 0.25, "ofi": 0.25})
        
        # 2. 对四大因子权重施加高斯突变
        total_weight = 0.0
        mutated_weights = {}
        for factor in factors:
            original_val = base_weights.get(factor, 0.25)
            mutated_val = max(0.01, random.gauss(original_val, 0.10))
            mutated_weights[factor] = mutated_val
            total_weight += mutated_val
            
        # 3. 强制重新归一化
        for factor in factors:
            mutated_weights[factor] = round(mutated_weights[factor] / total_weight, 4)
            
        # 4. 封装进 'weights' 子字典
        mutant["weights"] = mutated_weights
        
        # 5. 对开火阈值进行微调
        orig_threshold = base_gene.get("threshold", 0.80)
        mutated_threshold = orig_threshold + random.gauss(0, 0.02)
        mutant["threshold"] = round(max(0.60, min(0.95, mutated_threshold)), 3)
        mutant["desc"] = f"突变体-{datetime.now().strftime('%H%M%S')}"
        
        return mutant

    # ==========================================
    # 辅助审计：评估单一基因的绝对战斗力
    # ==========================================
    def _evaluate_gene_combat_power(
        self, gene_name: str, gene: Dict[str, float], market_df: pd.DataFrame, forward_returns: pd.Series
    ) -> Dict[str, float]:
        """
        计算特定基因在历史切片上的火力指标。
        指标包括：Rank IC (全市场预测有效性), Top-10 胜率, Top-10 均回。
        """
        # 1. 使用数学引擎对横截面进行打分
        scored_df = QUANT_ENGINE.process_market_matrix(market_df, gene)
        
        if scored_df.empty or "score" not in scored_df.columns:
            return {"ic": 0.0, "win_rate": 0.0, "top_return": 0.0}

        # 构建分数序列，索引设为股票代码以便对齐
        # 假设 scored_df 中包含 代码 列
        score_series = scored_df.set_index("代码")["score"]
        
        # 2. 调用引擎计算斯皮尔曼秩信息系数 (Rank IC)
        ic_value = QUANT_ENGINE.calculate_rank_ic(score_series, forward_returns)
        
        # 3. 计算极限头部攻击力 (Top-10 标的实战表现)
        # 选出该基因评分最高的前10名标的
        top_10_代码 = scored_df.sort_values(by="score", ascending=False).head(10)["代码"].values
        
        # 提取这些标的在下一期的真实收益
        top_10_returns = [
            forward_returns.get(代码, 0.0) 
            for 代码 in top_10_代码 
            if 代码 in forward_returns.index
        ]
        
        if top_10_returns:
            win_count = sum(1 for r in top_10_returns if r > 0)
            win_rate = win_count / len(top_10_returns)
            avg_return = sum(top_10_returns) / len(top_10_returns)
        else:
            win_rate = 0.0
            avg_return = 0.0

        logger.debug(f"[{gene_name}] 评估完毕: IC={ic_value:.4f}, 胜率={win_rate*100:.1f}%, 均回={avg_return*100:.2f}%")
        
        return {
            "ic": ic_value,
            "win_rate": win_rate,
            "top_return": avg_return
        }

    # ==========================================
    # 功能1：每日基因进化主循环 (Daily Evolution Main Loop)
    # ==========================================
    async def run_daily_evolution(self, market_df: pd.DataFrame, forward_returns: pd.Series) -> None:
        """
        基因竞技场决斗主控逻辑。
        
        :param market_df: T日的量价横截面数据
        :param forward_returns: T+1日的真实收益率序列 (Series，以代码为index)
        """
        logger.info("⚔️ [基因竞技场] 开启大逃杀！载入冠军与挑战者基因...")
        # ==========================================
    # 功能1：每日基因进化主循环 (Daily Evolution Main Loop)
    # ==========================================
    async def run_daily_evolution(self, market_df: pd.DataFrame, forward_returns: pd.Series) -> None:
        """
        基因竞技场决斗主控逻辑。
        
        :param market_df: T日的量价横截面数据
        :param forward_returns: T+1日的真实收益率序列 (Series，以代码为index)
        """
        logger.info("⚔️ [基因竞技场] 开启大逃杀！载入冠军与挑战者基因...")

        # ========================================================
        # 👉 插入开始：[补丁] TickFlow 备用补全逻辑 
        # ========================================================
        if market_df.empty:
            logger.warning("⚠️ 传入的进化素材 (market_df) 为空，尝试通过 TickFlow 降级补全...")
            try:
                from data.tickflow_adapter import TickFlowAdapter
                # 适配器会自动读取 core.config 中的 TICKFLOW_API_KEY
                adapter = TickFlowAdapter(GLOBAL_CONFIG.TICKFLOW_API_KEY)
                if adapter.is_healthy():
                    # 容灾默认标的池：当全市场快照失效时，拉取核心宽基权重股进行进化测试
                    fallback_codes = ['000001', '600519', '000858', '300750'] 
                    kline_df = await asyncio.to_thread(adapter.fetch_kline, fallback_codes, "1d", 1)
                    if kline_df is not None and not kline_df.empty:
                        logger.info("✅ 已成功使用 TickFlow K线数据拯救本次进化任务")
                        market_df = kline_df
            except Exception as e:
                logger.error(f"❌ TickFlow 容灾拉取彻底失败: {e}")
        # ========================================================
        # 👈 插入结束
        # ========================================================

        # 1. 提取当前配置库中的参赛选手
        pool = GLOBAL_CONFIG.GENE_POOL
        # 确保从全局配置对象中正确读取基因池
        # 1. 提取当前配置库中的参赛选手
        pool = GLOBAL_CONFIG.GENE_POOL
        # 确保从全局配置对象中正确读取基因池
        champion_gene = pool.get("CHAMPION")
        challenger_gene = pool.get("CHALLENGER")

        if not champion_gene or not challenger_gene:
            logger.error("基因库异常，缺失必要的 CHAMPION 或 CHALLENGER 基因实体！")
            return

        # 2. 执行双盲测试：让双方对同一份市场快照进行打分并检验真实结果
        champ_stats = self._evaluate_gene_combat_power("CHAMPION", champion_gene, market_df, forward_returns)
        chall_stats = self._evaluate_gene_combat_power("CHALLENGER", challenger_gene, market_df, forward_returns)

        # 3. 基因夺舍裁决 (Body Snatching Logic)
        # 挑战者必须在 Rank IC 上显著击败老王 (大于 1.05 倍的优势)，
        # 并且其实盘高分池的胜率不能低于老王。因为 IC 衡量全市场预测力，胜率衡量头部提款能力。
        
        is_usurped = False
        winner_name = "CHAMPION (旧王卫冕)"
        
        # 【防范负 IC 假突破】：必须确保挑战者 IC 为正且具有实际意义 (> 0.02)
        if chall_stats["ic"] > 0.02 and chall_stats["ic"] > (champ_stats["ic"] * 1.05) and chall_stats["win_rate"] >= champ_stats["win_rate"]:
            is_usurped = True
            winner_name = "CHALLENGER (新王登基)"
            
            logger.warning(f"👑 [夺舍发生] 挑战者以绝对优势击败旧王！")
            
            # 新王上位：挑战者变成冠军
            new_champion = challenger_gene.copy()
            # 失败者被销毁，由新王繁殖产生更强的新挑战者
            new_challenger = self._generate_mutant(new_champion)
        else:
            logger.info("🛡️ [卫冕成功] 冠军基因顶住了突变者的冲击，继续执掌实盘。")
            
            new_champion = champion_gene.copy()
            # 原挑战者被认为方向错误，基于冠军的 DNA 重新突变生成新挑战者
            new_challenger = self._generate_mutant(new_champion)

        # 4. 固化突变结果到内存基因池
        GLOBAL_CONFIG.GENE_POOL["CHAMPION"] = new_champion
        GLOBAL_CONFIG.GENE_POOL["CHALLENGER"] = new_challenger

        # ==========================================
        # 功能3：持久化与战报推送 (Persistence & Reporting)
        # ==========================================
        today_str = datetime.now().strftime("%Y-%m-%d")
        
        # [防错建表] 确保数据库表存在 (防御性编程)
        await DB.execute_write("""
            CREATE TABLE IF NOT EXISTS gene_evolution (
                date TEXT PRIMARY KEY,
                winner TEXT,
                champ_ic REAL,
                champ_win REAL,
                chall_ic REAL,
                chall_win REAL,
                new_champ_json TEXT,
                new_chall_json TEXT
            )
        """)
        
        # 写入数据库审计日志
        sql = """
            REPLACE INTO gene_evolution 
            (date, winner, champ_ic, champ_win, chall_ic, chall_win, new_champ_json, new_chall_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """
        params = (
            today_str,
            winner_name,
            champ_stats["ic"],
            champ_stats["win_rate"],
            chall_stats["ic"],
            chall_stats["win_rate"],
            json.dumps(new_champion),
            json.dumps(new_challenger)
        )
        try:
            await DB.execute_write(sql, params)
        except Exception as e:
            logger.error(f"基因进化轨迹持久化失败: {e}")

        # 组装极光战报文本
        report_content = f"""
### 🧬 赛博猎手进化日志 [{today_str}]
**竞技场决议**: {winner_name}

#### 📊 战损评估 (Combat Stats)
| 阵营 | Rank IC (信息系数) | Top-10胜率 | Top-10均回 |
| :--- | :--- | :--- | :--- |
| **👑 冠军** | `{champ_stats['ic']:.4f}` | `{champ_stats['win_rate']*100:.1f}%` | `{champ_stats['top_return']*100:.2f}%` |
| **⚔️ 挑战者** | `{chall_stats['ic']:.4f}` | `{chall_stats['win_rate']*100:.1f}%` | `{chall_stats['top_return']*100:.2f}%` |

#### 🧬 新世代基因库覆写 (Next-Gen DNA)
**新任 CHAMPION (实盘生效)**:
`alpha`: {new_champion['weights']['alpha']}, `mom`: {new_champion['weights']['mom']}, `liq`: {new_champion['weights']['liq']}, `ofi`: {new_champion['weights']['ofi']}
(投委会开火阈值: `{new_champion['threshold']}`)

**下一代突变 CHALLENGER (暗中蛰伏)**:
`alpha`: {new_champion['weights']['alpha']}, `mom`: {new_champion['weights']['mom']}, `liq`: {new_champion['weights']['liq']}, `ofi`: {new_champion['weights']['ofi']}
***
> **进化审计**: {"夺舍机制已激活，Alpha因子的衰减被新鲜基因对冲。" if is_usurped else "现任冠军基因组依然高度适应当前市场环境。"}
"""
        # 调用极光引擎将大逃杀纪要推送到手机
        await REPORTER.push_report(title="【基因大逃杀纪要】", content=report_content.strip())


# ==========================================
# 实例化全局单例进化引擎
# ==========================================
# 供夜间批处理调度器 import 调用: from quant.evolution import EVOLUTION_ENGINE
EVOLUTION_ENGINE = GeneArena()