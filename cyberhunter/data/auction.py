# -*- coding: utf-8 -*-
"""
CyberHunter (赛博猎手) 工业级A股量化交易系统
核心模块: quant/auction.py
模块功能: 盘前集合竞价战术雷达 (Auction Analyzer)
架构师备注: 
集合竞价是A股最具博弈价值的9分15秒。散户在此时通常还在迷茫，而大资金已经通过隔夜挂单完成了抢筹或派发。
本模块强制在 09:25 撮合结束至 09:30 开盘前执行。
我们通过筛选“一字板”、“爆量高开”和“极限弱转强”三种微观结构，提前锁定今日主升浪发源地。
"""

import logging
from datetime import datetime
from typing import Dict, Any, Optional, List
import pandas as pd
import akshare as ak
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

# 导入底层基建
from core.config import CONFIG as GLOBAL_CONFIG

logger = logging.getLogger("CyberHunter.AuctionAnalyzer")
logger.setLevel(logging.INFO)


class AuctionAnalyzer:
    """
    盘前竞价战术分析雷达
    捕捉开盘前主力资金的极端异动轨迹。
    """

    def __init__(self):
        logger.info("[Auction] 盘前竞价战术雷达 (AuctionAnalyzer) 已挂载。")

     # ==========================================
    # 功能1：竞价数据源捕获与清洗 (Fetch Auction Data)
    # ==========================================
    def _fetch_with_multi_routing(self):
        """同步五级容灾抓取 (Tushare -> 东财 -> 腾讯 -> 新浪 -> Baostock)"""
        import random, time, pandas as pd
        time.sleep(random.uniform(0.3, 1.0))

        # 第1级：Tushare Pro
        try:
            from core.config import CONFIG as GLOBAL_CONFIG
            import tushare as ts
            ts.set_token(GLOBAL_CONFIG.TUSHARE_TOKEN)
            pro = ts.pro_api()
            df = pro.realtime_quote()
            if df is not None and not df.empty:
                df.rename(columns={"NAME": "名称", "TS_CODE": "代码", "PRICE": "最新价", "PCT_CHANGE": "涨跌幅", "TURN_OVER": "换手率", "VOL_RATIO": "量比"}, inplace=True)
                return df
        except Exception:
            logger.warning("[Auction] Tushare失效，切换东财")

        # 第2级：东方财富
        try:
            df = ak.stock_zh_a_spot_em()
            if df is not None and not df.empty: return df
        except Exception:
            logger.warning("[Auction] 东财失效，切换腾讯")

        # 第3级：腾讯
        try:
            df = ak.stock_zh_a_spot_tx()
            if df is not None and not df.empty: return df
        except Exception:
            logger.warning("[Auction] 腾讯失效，切换新浪")

        # 第4级：新浪
        try:
            df = ak.stock_zh_a_spot()
            if df is not None and not df.empty: return df
        except Exception:
            logger.warning("[Auction] 新浪失效，切换Baostock")

        # 第5级：Baostock (保底)
        try:
            import baostock as bs
            bs.login()
            today = pd.Timestamp.now().strftime("%Y-%m-%d")
            rs = bs.query_all_stock(today)
            if rs.error_code == '0':
                stocks = rs.get_data()
                all_data = []
                for code in stocks['code'].tolist()[:80]:
                    prefix = "sh." if code.startswith(("6", "9")) else "sz."
                    rs_k = bs.query_history_k_data_plus(prefix + code, "date,code,close,pctChg,turn,volume,amount", start_date=today, end_date=today, frequency="d", adjustflag="2")
                    if rs_k.error_code == '0':
                        data = rs_k.get_data()
                        if not data.empty: all_data.append(data)
                bs.logout()
                if all_data:
                    df = pd.concat(all_data, ignore_index=True)
                    df.rename(columns={"code": "代码", "close": "最新价", "pctChg": "涨跌幅", "turn": "换手率", "volume": "成交量", "amount": "成交额"}, inplace=True)
                    df["涨跌幅"] = pd.to_numeric(df["涨跌幅"], errors="coerce")
                    df["量比"] = 1.0
                    return df
        except Exception:
            logger.error("[Auction] Baostock也失效，全军覆没")

        return None

    def fetch_auction_data(self) -> Optional[pd.DataFrame]:
        try:
            return self._fetch_with_multi_routing()
        except Exception as e:
            logger.error(f"竞价抓取崩溃: {e}")
            return None

    # ==========================================
    # 功能2：竞价核心逻辑分析与战术萃取 (Tactical Analysis)
    # ==========================================
    def analyze(self, df: pd.DataFrame) -> Dict[str, Any]:
        """
        执行竞价分析核心逻辑，剥离出三大主力形态。
        """
        
        if df.empty:
            
            return {"report": "竞价数据为空，雷达扫描失败。", "strong_stocks": []}

        # ----------------------------------------
        # 1. 基础数据清洗与类型强制转换
        # ----------------------------------------
        # 强制数值类型，防止字符串导致比较异常
        # ----------------------------------------
        # 2. 战术标的筛选 (三大主力意图拆解)
        # ----------------------------------------
        
        # 【战术分类 1】 一字板 (Limit Up)
        limit_up_df = df[df["涨跌幅"] >= 9.5].copy()

        # 【战术分类 2】 爆量高开 (Explosive High Open)
        explosive_open_df = df[
            (df["涨跌幅"] >= 3.0) & 
            (df["涨跌幅"] < 9.5) & 
            (df["量比"] >= 10.0)
        ].copy()

        # 【战术分类 3】 弱转强极限黑马 (Weak-to-Strong)
        weak_to_strong_df = df[
            (df["涨跌幅"] >= 0.0) & 
            (df["涨跌幅"] < 3.0) & 
            (df["量比"] >= 20.0)
        ].copy()

        # ----------------------------------------
        # 3. 汇总与去重
        # ----------------------------------------
        frames = []
        if not limit_up_df.empty:
            frames.append(limit_up_df)
        if not explosive_open_df.empty:
            frames.append(explosive_open_df)
        if not weak_to_strong_df.empty:
            frames.append(weak_to_strong_df)

        if frames:
            merged_df = pd.concat(frames)
            merged_df = merged_df.drop_duplicates(subset=["代码"])
            strong_stocks = merged_df.to_dict(orient="records")
        else:
            merged_df = pd.DataFrame()
            strong_stocks = []
        # 4. 生成可视化战报
        # ----------------------------------------
        report_markdown = self._generate_report(limit_up_df, explosive_open_df, weak_to_strong_df)

        return {
            "report": report_markdown,
            "strong_stocks": strong_stocks
        }

    # ==========================================
    # 功能3：生成极光竞价战报 (Generate Markdown Report)
    # ==========================================
    def _generate_report(self, limit_up_df: pd.DataFrame, explosive_open_df: pd.DataFrame, weak_to_strong_df: pd.DataFrame) -> str:
        """
        生成直观、专业的 Markdown 格式战报，供 ServerChan 等渠道推送。
        展示每一类的 TOP 5，突出当前竞价情绪特征。
        """
        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        # 排序：一字板按成交额排序 (看谁锁定资金最多)，其余按量比排序 (看谁异动最剧烈)
        limit_up_top5 = limit_up_df.sort_values(by="成交额", ascending=False).head(5) if not limit_up_df.empty else pd.DataFrame()
        explosive_top5 = explosive_open_df.sort_values(by="量比", ascending=False).head(5) if not explosive_open_df.empty else pd.DataFrame()
        weak_to_strong_top5 = weak_to_strong_df.sort_values(by="量比", ascending=False).head(5) if not weak_to_strong_df.empty else pd.DataFrame()

        report = f"""
### 1. 赛博猎手：盘前竞价战术雷达
**扫描时间**: {now_str}
**全场总异动标的数量**: {len(limit_up_df) + len(explosive_open_df) + len(weak_to_strong_df)} 只

***

#### 2. 战术分类 1：极光一字板 (隔夜筹码封死)
*主力意图：不计成本锁死流动性，龙头信仰的核心定盘星。*(TOP 5 按资金量)
{self._format_table(limit_up_top5)}

#### 3. 战术分类 2：爆量高开 (主力集中抢筹)
*主力意图：跳空高开且量比>10，多头倾泻弹药，盘中封板概率极高。*(TOP 5 按量比)
{self._format_table(explosive_top5)}

#### 4. 战术分类 3：极限弱转强 (隐秘黑马)
*主力意图：涨幅微弱但量比>20。核按钮被撬开或资金水下抢暴仓，极易引发分歧转一致的暴涨。*(TOP 5 按量比)
{self._format_table(weak_to_strong_top5)}

***
> **交易准则**: 竞价选股为左侧预判，切勿直接盲目市价挂单。必须结合 09:30 开盘后的承接力，待 Z-Score 和 AI 投委会的二次确认后再行出击。
"""
        return report.strip()

    # ==========================================
    # 功能4：私有辅助表格格式化 (Markdown Table Formatter)
    # ==========================================
    def _format_table(self, df: pd.DataFrame) -> str:
        """
        将 DataFrame 的核心列格式化为标准 Markdown 表格。
        """
        if df.empty:
            return "> 暂无符合条件的异动标的\n"

        # 期望展示的核心字段
        target_cols = {"代码": "代码", "名称": "名称", "最新价": "价格", "涨跌幅": "涨幅(%)", "量比": "量比"}
        
        # 筛出实际存在的列
        available_cols = [c for c in target_cols.keys() if c in df.columns]
        if not available_cols:
            return "> 数据列匹配失败\n"

        # 生成表头
        headers = [target_cols[c] for c in available_cols]
        header_line = "| " + " | ".join(headers) + " |"
        separator_line = "| " + " | ".join(["---"] * len(headers)) + " |"

        # 生成数据行
        row_lines = []
        for _, row in df.iterrows():
            # 针对不同列做简单的格式化呈现
            row_data = []
            for col in available_cols:
                val = row[col]
                if col == "涨跌幅":
                    row_data.append(f"{val:+.2f}")
                elif col == "量比":
                    row_data.append(f"{val:.2f}")
                elif col == "最新价":
                    row_data.append(f"{val:.2f}")
                else:
                    row_data.append(str(val))
            
            row_lines.append("| " + " | ".join(row_data) + " |")

        return "\n".join([header_line, separator_line] + row_lines) + "\n"


# ==========================================
# 实例化全局单例竞价雷达
# ==========================================
# 供全系统调度入口 import 调用: from data.auction import AUCTION_ANALYZER
AUCTION_ANALYZER = AuctionAnalyzer()