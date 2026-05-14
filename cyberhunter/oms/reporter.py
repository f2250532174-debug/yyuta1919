# -*- coding: utf-8 -*-
"""
CyberHunter (赛博猎手) 工业级A股量化交易系统
核心模块: oms/reporter.py
模块功能: 全局视觉推送与战报中心 (Aurora Reporter - 极光报告系统)
架构师备注: 
量化系统不能是“哑巴”。本模块是赛博猎手对外界发声的唯一咽喉。
我们通过 Server酱 将高频交易流水、风控告警和AI投委会的辩论纪要推送到移动端。
网络 I/O 是昂贵且不稳定的，因此所有的推送全部采用 aiohttp 异步封装，并自带防阻塞与本地日志降级设计。
"""

import logging
import asyncio
import aiohttp
from datetime import datetime
from typing import Dict, Any

# 导入全局配置以获取 Server酱 密钥
from core.config import CONFIG as GLOBAL_CONFIG

logger = logging.getLogger("CyberHunter.Reporter")
logger.setLevel(logging.INFO)

class AuroraReporter:
    """
    极光战报系统 (AuroraReporter)
    负责将系统内冰冷的多维张量和JSON状态，翻译成兼具“赛博朋克美学”与“华尔街黑话”的战报文本。
    """

    def __init__(self):
        # 提取 ServerChan 推送密钥
        self.send_key = GLOBAL_CONFIG.SERVERCHAN_KEY
        
        # 评估推送通道是否可用
        self._is_channel_active = bool(self.send_key and self.send_key.strip() != "YOUR_KEY_HERE")
        if self._is_channel_active:
            logger.info("📡 极光报告中心已挂载，Server酱推送通道 [就绪]。")
        else:
            logger.warning("📴 极光报告中心未检测到有效的 SERVERCHAN_KEY，已自动降级为 [本地日志模式]。")

    # ==========================================
    # 功能1：多通道异步推送核心 (Async Push Engine)
    # ==========================================
    async def push_report(self, title: str, content: str) -> None:
        """
        全异步 HTTP 推送核心。
        采用 Fire-and-Forget 模式。如果推送因为网络问题失败，仅打印 error 日志，
        绝不会抛出异常卡死主交易循环。
        """
        # 如果未配置密钥，安全降级至本地日志输出
        if not self._is_channel_active:
            logger.info(
                f"\n{'='*20} 极光战报 (本地降级模式) {'='*20}\n"
                f"【标题】: {title}\n"
                f"【正文】:\n{content}\n"
                f"{'='*64}"
            )
            return

        url = f"https://sctapi.ftqq.com/{self.send_key}.send"
        payload = {
            "title": title[:32],  # Server酱标题长度限制保护
            "desp": content       # Markdown 格式的正文
        }

        try:
            # 使用 aiohttp 建立异步连接，设置 10秒 绝对超时时间防止僵死
            async with aiohttp.ClientSession() as session:
                async with session.post(url, data=payload, timeout=10.0) as response:
                    if response.status == 200:
                        logger.debug(f"极光战报推送成功: {title}")
                    else:
                        logger.error(f"极光战报推送失败，HTTP状态码: {response.status}")
        except asyncio.TimeoutError:
            logger.error(f"极光战报推送超时，网络阻断: {title}")
        except Exception as e:
            logger.error(f"极光战报推送发生未知故障: {e}")

    # ==========================================
    # 功能2：极光战报生成 (Flash Report Builder)
    # ==========================================
    def build_flash_report(self, signal: Dict[str, Any], decision: Dict[str, Any], macro_context: Dict[str, Any] = None) -> str:
        """
        极光战报排版引擎 (倒金字塔视觉设计)
        
        【设计哲学】
        顶级操盘手在盯盘时，视线停留时间不超过3秒。
        战报必须呈倒金字塔：结论最上 -> 核心因子居中 -> 晦涩的论证过程沉底。
        """
        # 提取基础数据，默认防空处理
        code = signal.get("code", "000000")
        name = signal.get("name", "未知标的")
        action = decision.get("action", "IGNORE")
        confidence = float(decision.get("confidence", 0.0))
        reason = decision.get("reason", "无明确理由")
        
        # 提取数理因子
        score_val = float(signal.get("math_score", 0.0))
        hurst_val = float(signal.get("hurst", 0.5))
        z_total = float(signal.get("z_total", 0.0))
        
        # 将冷冰冰的数字转化为评级标签 (S/A/B/C/D)
        # 此处复刻了 math_engine 的标签视觉
        if score_val >= 0.95: rank_label = "🔥 S级 [极值异动]"
        elif score_val >= 0.85: rank_label = "⚔️ A级 [强势领涨]"
        elif score_val >= 0.60: rank_label = "🛡️ B级 [温和跟涨]"
        else: rank_label = "🧊 弱势或杂音"

        # 趋势性鉴定 (Hurst > 0.6 为明确主升浪趋势)
        hurst_tag = "🚀 趋势爆发" if hurst_val >= 0.60 else "⚖️ 均值震荡"
        
        # 提取 AI 辩论日志 (通常由 agents/committee.py 封装在 signal 中)
        committee_log = signal.get("committee_log", "未捕获投委会辩论记录")
        time_str = datetime.now().strftime("%H:%M:%S")

        # ----------------------------------------
        # 组装 Markdown 极光排版
        # ----------------------------------------
        report = f"""
### ⚡ 赛博猎手执行决议 [{action}]
**时间**: {time_str} | **标的**: [{name} ({code})](https://xueqiu.com/S/SH{code})
**终极置信度**: `{confidence*100:.1f}%`
**风控裁决**: {reason}
***

### 📊 利维坦数理透视 (Math Perspective)
- **多因子综合评级**: {rank_label} (胜率打分: {score_val:.4f})
- **Z-Score(暴露度)**: `{z_total:.2f}` 个标准差
- **Hurst(分形特征)**: `{hurst_val:.3f}` ({hurst_tag})
- **OFI(微观订单流)**: `{float(signal.get('ofi_z', 0.0)):.2f}`

***

### 🏛️ 投委会暗房纪要 (Debate Log)
> {committee_log}

***

<details>
<summary>📖 赛博猎手量化参数参考词典 (点击展开)</summary>

- **Z-Score**: 截面标准化得分。`> 2.0`代表其表现击败了全市场97%的标的，属于绝对龙头信号。
- **Hurst(赫斯特指数)**: 衡量股价长期记忆性。`H=0.5`为随机漫步；`H>0.65`说明趋势将自我延续，适合追涨；`H<0.4`为均值回归，代表随时可能见顶反转。
- **OFI(订单流失衡)**: 追踪微观盘口吃单力度。正数说明大资金在主动向上扫货（买盘强），负数说明大资金在向下砸盘抛售。
- **S/A/B/C/D 评级**: 数理引擎基于累积概率分布(CDF)给出的胜率标度。S级为系统必打标的。
</details>
"""
        return report.strip()

    # ==========================================
    # 功能3：系统体检报告 (Diagnostic Status)
    # ==========================================
    async def push_diagnostic_report(self, status: Dict[str, bool]) -> None:
        """
        生成系统级健康状态体检报告。
        在系统拉起 (Startup) 或定时心跳 (Heartbeat) 时被调用，审计底层基础组件。
        """
        # 将布尔值转换为直观的赛博状态图标
        def get_icon(is_healthy: bool) -> str:
            return "✅ [在线/正常]" if is_healthy else "❌ [离线/异常]"

        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        
        md_content = f"### 🩻 赛博猎手系统内核自检报告\n**扫描时间**: {now_str}\n\n"
        
        # 动态遍历传入的各模块状态字典
        for module_name, is_healthy in status.items():
            md_content += f"- **{module_name}**: {get_icon(is_healthy)}\n"

        # 总体评估：只要有任何一个核心组件异常，则整体判定为危险状态
        all_clear = all(status.values())
        if all_clear:
            md_content += "\n**系统总评**: 🟢 各级点火系统全部就绪，猎手引擎已进入寻雷巡航模式。"
        else:
            md_content += "\n**系统总评**: 🚨 存在核心基建离线！请立即排查报错日志，系统已启动底层熔断保护。"

        # 调用自身的推送通道发送
        await self.push_report(
            title="【CyberHunter】内核启动自检报告", 
            content=md_content
        )


# ==========================================
# 实例化全局单例极光战报系统
# ==========================================
# 供全系统 import 调用: from oms.reporter import REPORTER
# ==========================================
# 战报生成核心 (Report Generation Core)
# ==========================================
def _build_flash_report(self, signal: Dict[str, Any], decision: Dict[str, Any], macro_context: str) -> str:
    """
    极光战报排版引擎 (倒金字塔视觉设计)
    """
    # 提取基础数据
    code = signal.get("code", "000000")
    name = signal.get("name", "未知标的")
    action = decision.get("action", "IGNORE")        
    confidence = float(decision.get("confidence", 0.0))
    reason = decision.get("reason", "无明确理由")
        
    # 提取数理因子
    score_val = float(signal.get("math_score", 0.0))
    hurst_val = float(signal.get("hurst", 0.5))
    z_total = float(signal.get("z_total", 0.0))
    
    # 评级标签
    if score_val >= 0.95: rank_label = "🔥 S级 [极值异动]"
    elif score_val >= 0.85: rank_label = "⚔️ A级 [强势领涨]"
    elif score_val >= 0.60: rank_label = "🛡️ B级 [温和跟涨]"
    else: rank_label = "🧊 弱势或杂音"

    # 趋势性鉴定
    hurst_tag = "🚀 趋势爆发" if hurst_val >= 0.60 else "⚖️ 均值震荡"
        
    # 提取 AI 辩论日志
    committee_log = signal.get("committee_log", "未捕获投委会辩论记录")
    time_str = datetime.now().strftime("%H:%M:%S")

    # 组装 Markdown 极光排版
    report = f"""
### ⚡ 赛博猎手执行决议 [{action}]
**时间**: {time_str} | **标的**: {name} ({code})
**终极置信度**: `{confidence*100:.1f}%`
**风控裁决**: {reason}
***

### 📊 利维坦数理透视 (Math Perspective)
- **多因子综合评级**: {rank_label} (胜率打分: {score_val:.4f})
- **Z-Score(暴露度)**: `{z_total:.2f}` 个标准差
- **Hurst(分形特征)**: `{hurst_val:.3f}` ({hurst_tag})
- **OFI(微观订单流)**: `{float(signal.get('ofi_z', 0.0)):.2f}`

***

### 🏛️ 投委会暗房纪要 (Debate Log)
> {committee_log}

***

<details>
<summary>📖 赛博猎手量化参数参考词典 (点击展开)</summary>

- **Z-Score**: 截面标准化得分。`> 2.0`代表其表现击败了全市场97%的标的。
- **Hurst(赫斯特指数)**: 衡量股价长期记忆性。`H>0.65`说明趋势将自我延续。
- **OFI(订单流失衡)**: 正数说明大资金在主动向上扫货（买盘强）。
- **S/A/B/C/D 评级**: 数理引擎基于累积概率分布(CDF)给出的胜率标度。
</details>
"""
    return report.strip()
REPORTER = AuroraReporter()
