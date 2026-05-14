# -*- coding: utf-8 -*-
"""
赛博猎手 (CyberHunter) 战术模块: utils/market_pulse.py
模块功能: 市场全景脉搏监控器 (Market Pulse Monitor)
"""
import logging
import os
import json
import pandas as pd
import numpy as np
from datetime import datetime, timedelta, time
import akshare as ak
from data.cleanser import CLEANSER
from core.config import CONFIG as GLOBAL_CONFIG

logger = logging.getLogger("CyberHunter.MarketPulse")

class MarketPulseMonitor:
    def __init__(self):
        # 日志存储路径
        self.log_dir = os.path.join("/root/cyberhunter", "data", "volume_logs")
        if not os.path.exists(self.log_dir):
            os.makedirs(self.log_dir)
        
        # 四大指数代码 (akshare接口格式)
        self.indices = {
            "上证指数": "000001",
            "深证成指": "399001",
            "科创50": "000688",
            "创业板指": "399006"
        }

    def fetch_index_values(self) -> dict:
        """获取四大指数的实时点位和涨跌幅"""
        import os
        if os.getenv("CYBER_TEST_MODE") == "1":
            return {
                "上证指数": {"price": 3350.0, "pct_change": 0.5},
                "深证成指": {"price": 11000.0, "pct_change": -0.3},
                "科创50": {"price": 1000.0, "pct_change": 1.2},
                "创业板指": {"price": 2200.0, "pct_change": -0.8}
            }
        if not hasattr(self, '_idx_fail_count'):
            self._idx_fail_count = 0
            self._idx_fail_time = 0.0
        result = {}
        try:
            df = ak.stock_zh_index_spot_em()
            if df is None or df.empty:
                return result
            for name, code in self.indices.items():
                row = df[df["代码"] == code]
                if not row.empty:
                    price_col = "最新价" if "最新价" in row.columns else "close"
                    pct_col = "涨跌幅" if "涨跌幅" in row.columns else "pct_change"
                    result[name] = {
                        "price": float(row.iloc[0][price_col]),
                        "pct_change": float(row.iloc[0][pct_col])
                    }
            return result
        except Exception as e:
            logger.error(f"获取指数数据失败: {e}")
            self._idx_fail_count += 1
            self._idx_fail_time = time.time()
            return result
    def fetch_market_snapshot(self) -> dict:
        """获取全市场涨跌家数与涨停跌停数据"""
        import os
        if os.getenv("CYBER_TEST_MODE") == "1":
            return {
                "up_count": 1200, "down_count": 800, "flat_count": 200,
                "limit_up_count": 45, "limit_down_count": 12
            }
        if not hasattr(self, '_fail_count'):
            self._fail_count = 0
            self._fail_time = 0.0
        if self._fail_count >= 5 and time.time() - self._fail_time < 600:
            return {"up_count": 0, "down_count": 0, "flat_count": 0, "limit_up_count": 0, "limit_down_count": 0}
        if time.time() - self._fail_time >= 600:
            self._fail_count = 0
        try:
            from data.cleanser import CLEANSER
            df = ak.stock_zh_a_spot_em()
            if df is None or df.empty:
                return {}
            df = CLEANSER.align_market_snapshot(df)
            if df.empty:
                return {}
            up_count = int((df["涨跌幅"] > 0).sum())
            down_count = int((df["涨跌幅"] < 0).sum())
            flat_count = int((df["涨跌幅"] == 0).sum())
            limit_up_count = int((df["涨跌幅"] >= 9.5).sum())
            limit_down_count = int((df["涨跌幅"] <= -9.5).sum())
            return {
                "up_count": up_count, "down_count": down_count,
                "flat_count": flat_count,
                "limit_up_count": limit_up_count, "limit_down_count": limit_down_count
            }
        except Exception as e:
            logger.error(f"获取市场涨跌数据失败: {e}")
            return {}

    def record_volume_slice(self):
        """记录当前15分钟的上证指数成交量切片到本地日志"""
        try:
            now = datetime.now()
            today_str = now.strftime("%Y%m%d")
            
            # 计算当前时间所属的15分钟切片
            # 例如 09:45 属于 "09:30-09:45" 这个切片
            from datetime import time
            if now.time() < time(9, 30):
                return  # 还没开盘
            
            # 获取上证指数分时数据
            df = ak.stock_zh_a_hist_min_em(symbol="000001", period="15", adjust="qfq")
            if df is None or df.empty:
                return
            
            # 取最新一条数据
            latest = df.iloc[-1]
            time_key = latest["时间"]  # 例如 "0930", "0945", "1000"
            volume = float(latest["成交量"])
            
            # 写入日志文件
            log_file = os.path.join(self.log_dir, f"volume_{today_str}.jsonl")
            record = {
                "timestamp": now.strftime("%H:%M:%S"),
                "time_slice": time_key,
                "volume": volume,
                "date": today_str
            }
            
            with open(log_file, "a", encoding="utf-8") as f:
                f.write(json.dumps(record, ensure_ascii=False) + "\n")
                
            logger.debug(f"量能切片记录: {time_key} -> {volume}")
            
        except Exception as e:
            logger.error(f"记录量能切片失败: {e}")

    def generate_pulse_report(self) -> str:
        """生成市场全景脉搏可视化报告"""
        # 1. 获取指数数据
        index_data = self.fetch_index_values()
        
        # 2. 获取涨跌家数
        market_data = self.fetch_market_snapshot()
        
        # 3. 构建可视化进度条
        index_lines = []
        for name, data in index_data.items():
            pct = data.get("pct_change", data.get("涨跌幅", 0.0))
            # 根据涨跌幅构建进度条 (范围 -10% 到 +10%)
            bar_length = max(0, min(20, int((pct + 5) * 2)))  # 映射到 0-20 的进度条
            bar = "█" * bar_length + "░" * (20 - bar_length)
            sign = "🔻" if pct < 0 else "🔺"
            price_val = data.get('price', data.get('最新价', 0.0))
            index_lines.append(f"{sign} **{name}**: {price_val:.2f} ({pct:+.2f}%) {bar}")
        
        # 4. 涨跌家数可视化
        up = market_data.get("up_count", 0)
        down = market_data.get("down_count", 0)
        flat = market_data.get("flat_count", 0)
        total = up + down + flat
        up_ratio = (up / total * 100) if total > 0 else 0
        down_ratio = (down / total * 100) if total > 0 else 0
        
        # 涨停/跌停统计
        limit_up = market_data.get("limit_up_count", 0)
        limit_down = market_data.get("limit_down_count", 0)
        
        now_str = datetime.now().strftime("%H:%M:%S")
        
                # 涨跌停情绪解读
        if limit_up >= 80:
            limit_mood = "🔥 涨停家数极多，市场极度亢奋，警惕午后炸板潮。"
        elif limit_up >= 40:
            limit_mood = "⚡ 涨停家数较多，短线赚钱效应良好，可积极参与。"
        elif limit_up >= 10:
            limit_mood = "📊 涨停家数温和，市场情绪正常，结构性行情为主。"
        else:
            limit_mood = "❄️ 涨停家数稀少，市场情绪冷淡，管住手是上策。"

        report = f"""
### 📊 市场全景脉搏 [{now_str}]

#### 📈 四大指数
{chr(10).join(index_lines)}

#### ⚖️ 涨跌家数统计
🔴 上涨: **{up}** 家 ({up_ratio:.1f}%) | 🟢 下跌: **{down}** 家 ({down_ratio:.1f}%) | ⚪ 平盘: **{flat}** 家

#### 🔥 极端情绪监控
🔴 涨停 (非ST): **{limit_up}** 家 | 🟢 跌停: **{limit_down}** 家

> {limit_mood}
> 量能切片日志已实时记录到 `data/volume_logs/` 目录，供盘后复盘分析。
"""

        return report.strip()


# 单例
MARKET_PULSE = MarketPulseMonitor()