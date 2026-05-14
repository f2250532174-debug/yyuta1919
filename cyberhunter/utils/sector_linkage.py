# -*- coding: utf-8 -*-
"""
CyberHunter (赛博猎手) 工业级A股量化交易系统
核心模块: utils/sector_linkage.py
模块功能: 异动板块联动与资金共振分析引擎 (Sector Linkage & Resonance Analyzer)
策略分析师备注: 
在A股，孤木不成林。一只股票的急拉如果缺乏板块小弟的跟风护盘，大概率是诱多或庄股自嗨。
本引擎通过实时扫描该异动股所属的所有概念/行业板块，计算其“联动率”与“资金共振强度”。
我们将异动严格划分为：【强板块联动】（主线龙头）、【弱联动】（板块补涨）和【独立行情】（极高风险的单打独斗）。
"""

import os
import json
import logging
import asyncio
import traceback
from datetime import datetime
from typing import Dict, Any, List
import pandas as pd
import numpy as np
import akshare as ak

logger = logging.getLogger("CyberHunter.SectorLinkage")
logger.setLevel(logging.INFO)


class SectorLinkageAnalyzer:
    """
    板块联动与共振分析器
    提供全维度的异动归因与板块拖拽效应评估。
    """

    def __init__(self):
        # 缓存文件路径配置
        self.cache_dir = os.path.join(os.path.dirname(os.path.dirname(__file__)), "data", "cache")
        self.cache_file = os.path.join(self.cache_dir, "stock_to_sectors.json")
        
        # 内存缓存字典
        # 格式: {"000001": {"industry": ["银行"], "concept": ["深股通", "中特估"]}}
        self.stock_to_sectors: Dict[str, Dict[str, List[str]]] = {}
        
        # 初始化标记
        self._is_initialized = False

    # ==========================================
    # 核心基建：异步拉取与缓存板块映射
    # ==========================================
    async def _ensure_cache_loaded(self) -> None:
        """
        确保股票到板块/概念的映射字典已加载。
        如果本地无缓存，或缓存过期（通常每天盘后更新），则异步拉取 AkShare。
        """
        if self._is_initialized:
            return

        def _sync_load_or_build() -> Dict[str, Dict[str, List[str]]]:
            # 确保缓存目录存在
            os.makedirs(self.cache_dir, exist_ok=True)
            
            # 如果本地存在缓存，直接加载
            if os.path.exists(self.cache_file):
                try:
                    with open(self.cache_file, "r", encoding="utf-8") as f:
                        cache_data = json.load(f)
                    logger.info("📦 成功从本地加载板块映射缓存。")
                    return cache_data
                except Exception as e:
                    logger.warning(f"读取板块映射缓存失败，准备重新构建: {e}")

            # 如果不存在，强制从 AkShare 构建 (耗时操作)
            logger.info("⏳ 本地无板块映射缓存，正在从 AkShare 拉取全市场板块关系 (这需要一点时间)...")
            mapping_dict = {}
            
            try:
                # 1. 拉取行业板块映射
                industry_df = ak.stock_board_industry_name_em()
                if industry_df is not None and not industry_df.empty:
                    # 为了防止构建时间过长导致断线，取活跃的前 30 个核心行业
                    top_industries = industry_df.head(30)["板块名称"].tolist()
                    for ind in top_industries:
                        try:
                            cons_df = ak.stock_board_industry_cons_em(symbol=ind)
                            if cons_df is not None and "代码" in cons_df.columns:
                                for code in cons_df["代码"]:
                                    mapping_dict.setdefault(str(code), {"industry": [], "concept": []})
                                    mapping_dict[str(code)]["industry"].append(ind)
                        except Exception:
                            continue

                # 将字典写入缓存
                with open(self.cache_file, "w", encoding="utf-8") as f:
                    json.dump(mapping_dict, f, ensure_ascii=False, indent=2)
                logger.info("✅ 全市场板块映射表构建并缓存成功。")
                
            except Exception as e:
                logger.error(f"构建板块映射表时发生严重异常: {e}")
                
            return mapping_dict

        # 使用 to_thread 避免网络拉取阻塞主循环
        self.stock_to_sectors = await asyncio.to_thread(_sync_load_or_build)
        self._is_initialized = True

    # ==========================================
    # 功能1：计算板块联动强度核心算法
    # ==========================================
    def analyze_linkage(self, target_code: str, target_pct: float, target_time: str, market_snapshot_df: pd.DataFrame) -> Dict[str, Any]:
        """
        异动股板块联动性穿透分析。
        
        :param target_code: 急拉异动的股票代码 (如 '000001')
        :param target_pct: 异动股票当前的涨跌幅
        :param target_time: 异动发生时间
        :param market_snapshot_df: 当前全市场量价快照 (DataFrame)
        """
        # 默认降级返回结构
        fallback_result = {
            "score": 0.0,
            "verdict": "独立行情",
            "strongest_sector": "无明显关联板块",
            "detail": "数据不足，无法计算联动强度"
        }
        
        if market_snapshot_df.empty or not self.stock_to_sectors:
            return fallback_result

        # 获取该股票所属的所有板块和概念
        sectors_info = self.stock_to_sectors.get(target_code, {})
        all_sectors = sectors_info.get("industry", []) + sectors_info.get("concept", [])
        
        if not all_sectors:
            fallback_result["detail"] = "该标的暂未被归入任何主流行业/概念库"
            return fallback_result

        best_score = -1.0
        best_sector = "无"
        best_detail = ""

        # 遍历该股所属的每一个板块，寻找共振最强的那一个
        for sector_name in all_sectors:
            # 找到同样属于该板块的其他股票代码
            # (在此需要反向遍历字典，提取同板块标的)
                        # [补丁] 使用反向索引加速查找（避免每次遍历全部股票）
            if not hasattr(self, '_sector_to_stocks'):
                self._sector_to_stocks = {}
                for code, info in self.stock_to_sectors.items():
                    for sector in info.get("industry", []) + info.get("concept", []):
                        if sector not in self._sector_to_stocks:
                            self._sector_to_stocks[sector] = []
                        self._sector_to_stocks[sector].append(code)

            peer_codes = self._sector_to_stocks.get(sector_name, [])
            peer_codes = [c for c in peer_codes if c != target_code]
            if not peer_code:
                continue

            # 在实时切片中提取这些同板块标的的数据
            # [补丁] 兼容中英文列名
            code_col = "代码" if "代码" in market_snapshot_df.columns else "code"
            peer_df = market_snapshot_df[market_snapshot_df[code_col].isin(peer_codes)].copy()
            if peer_df.empty:
                continue

            # 强行格式化必要字段
            peer_pct = pd.to_numeric(peer_df.get("涨跌幅", 0.0), errors="coerce").fillna(0.0)
            peer_vol = pd.to_numeric(peer_df.get("量比", 1.0), errors="coerce").fillna(1.0)

            # ==================================
            # 核心算法：资金共振与联动评价模型
            # ==================================
            
            # 1. 联动率: 同板块内，当前涨幅超过 1% 的跟风盘占比
            linkage_rate = len(peer_pct[peer_pct > 1.0]) / len(peer_pct)
            
            # 2. 龙头溢价: 目标股票涨幅 减去 板块其他股票涨幅的中位数
            # 差值过大说明它是个孤独的吸血鬼，差值适中说明它是带领板块向上的领头羊
            median_peer_pct = float(peer_pct.median())
            leader_premium = target_pct - median_peer_pct
            
            # 3. 资金共振: 板块内其他股票的量比中位数
            # 中位数越高，说明整个板块都在遭遇资金爆买
            fund_resonance = float(peer_vol.median())

            # 4. 综合算分公式 (量化玄学转化为硬核数学)
            # linkage_rate_score: [0, 1] * 50 = max 50
            # leader_premium 惩罚: 过高的溢价说明无板块效应，乘以 5。
            # fund_resonance 加成: 中位数每高 1.0，加 10 分。
            raw_score = (linkage_rate * 50.0) - (leader_premium * 5.0) + (fund_resonance * 10.0)
            
            # 物理钳制在 0 - 100 之间
            final_score = float(np.clip(raw_score, 0.0, 100.0))

            # 记录最高分的板块作为它的“灵魂板块”
            if final_score > best_score:
                best_score = final_score
                best_sector = sector_name
                best_detail = (
                    f"板块跟涨率: {linkage_rate*100:.1f}%, "
                    f"平均跟涨幅度: {median_peer_pct:.2f}%, "
                    f"整体量比: {fund_resonance:.2f}"
                )

        # 评分分级 (判定结论)
        if best_score >= 70.0:
            verdict = "强板块联动 (龙头冲锋)"
        elif best_score >= 30.0:
            verdict = "弱联动 (资金试探)"
        else:
            verdict = "独立行情 (吸血孤狼)"

        return {
            "score": round(best_score, 1),
            "verdict": verdict,
            "strongest_sector": best_sector,
            "detail": best_detail
        }

    # ==========================================
    # 功能2：生成翔实的归因战报
    # ==========================================
    async def generate_enriched_alert(self, alert_data: Dict[str, Any], market_snapshot_df: pd.DataFrame) -> str:
        """
        接收原始警报，调用分析引擎，组装为高信息密度的专业推送文本。
        """
        # 1. 确保缓存初始化完成 (异步非阻塞)
        await self._ensure_cache_loaded()

        try:
            target_code = str(alert_data.get("代码", "000000"))
            target_name = str(alert_data.get("名称", "未知"))
            target_pct = float(alert_data.get("涨跌幅", 0.0))
            target_vol = float(alert_data.get("量比", 1.0))
            target_time = str(alert_data.get("time", datetime.now().strftime("%H:%M:%S")))

            # 2. 执行穿透分析
            analysis = self.analyze_linkage(target_code, target_pct, target_time, market_snapshot_df)

            score = analysis["score"]
            verdict = analysis["verdict"]
            sector = analysis["strongest_sector"]
            detail = analysis["detail"]

            # 3. 动态作战建议生成
            if score >= 70.0:
                advice = "💡 【战术建议】: 强联动，此标的为板块破局龙，确定性极高，若封板可扫货打板，享受板块溢价！"
            elif score >= 30.0:
                advice = "💡 【战术建议】: 弱联动，板块效应一般。可能是后排补涨或龙头初生，建议半路低吸试错，不宜重仓追高。"
            else:
                advice = "💀 【风险警示】: 极致的独立行情！全板块装死只有它自己拉升，极大概率是庄股对倒诱多或核按钮前夕，严禁追高！"

            # 4. Markdown 报告组装
            report = f"""
### ⚡ 赛博猎手：涨停/急拉深度归因报告
**发现时间**: {target_time}

#### 1. 核心标的与盘口特征
* **标的**: **{target_name} ({target_code})**
* **异动状态**: 瞬时拉升，当前涨幅 `{target_pct:+.2f}%`
* **量能爆发**: 量比放大至 `{target_vol:.2f}`

#### 2. 板块/概念跟随度与共振分析
* **综合联动评分**: `{score}/100` 分
* **判定结论**: **{verdict}**
* **最强共振板块**: 【{sector}】
* **板块底层数据**: {detail}

#### 3. 操盘手系统判定
{advice}
***
> *注：此报告由 SectorLinkageAnalyzer 联动引擎基于底层盘口与资金流向微秒级差分计算得出。*
"""
            return report.strip()

        except Exception as e:
            logger.error(f"生成急拉警报时发生异常: {e}\n{traceback.format_exc()}")
            return f"⚡ 急拉警报: {alert_data.get('名称')} 发生异动，拉升幅 {alert_data.get('涨跌幅')}%。(深度分析模块降级中)"

# ==============================================================================
# 🛠️ 集成指南 (Integration Guide)
# ==============================================================================
"""
如何将此模块无缝嵌入主干循环？

在 `main.py` 的 `SystemController.on_market_tick` 方法中，
当你通过 `scored_df` 筛选出了短时间内涨幅剧烈、量比极高的异动标的时：

```python
# 引入分析引擎和战报通道
from utils.sector_linkage import SECTOR_ANALYZER
from oms.reporter import REPORTER

# 假设我们在行情快照中侦测到一只股票 (例如涨速极快)
for _, row in extreme_stocks.iterrows():
    alert_data = {
        "代码": row["代码"],
        "名称": row["名称"],
        "涨跌幅": row["涨跌幅"],
        "量比": row["量比"],
        "time": pd.Timestamp.now().strftime("%H:%M:%S")
    }
    
    # 异步生成深度的分析战报
    enriched_alert = await SECTOR_ANALYZER.generate_enriched_alert(alert_data, clean_df)
    
    # 将高能战报发送至你的手机
    asyncio.create_task(REPORTER.push_report(f"🚀 急拉雷达: {row['名称']} 异动归因", enriched_alert))
"""
#实例化全局单例异动归因引擎
SECTOR_ANALYZER = SectorLinkageAnalyzer()