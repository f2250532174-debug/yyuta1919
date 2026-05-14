# -*- coding: utf-8 -*-
"""
CyberHunter (赛博猎手) 工业级A股量化交易系统
核心模块: core/risk_control.py
模块功能: 全局风控与物理熔断中枢 (Global Risk Controller)
风控总监备注: 
华尔街的坟墓里躺满了曾经年化超过100%的天才，他们唯一的共同点就是无视了风控。
本模块是系统最底层的“防御性装甲”。一旦触发宏观流动性枯竭或账户净值致命回撤，
系统将立刻拉响 DEFCON 战备警报，强行剥夺 AI 投委会和 OMS 的开仓权限，执行物理锁死。
"""

import logging
from enum import Enum, unique
from typing import Dict, Any, Union
import pandas as pd

# 导入底层基建
from core.config import CONFIG as GLOBAL_CONFIG
from core.event_bus import BROKER
from core.exceptions import RiskControlError

# 防御性导入战报推送模块 (防止启动加载顺序导致的循环依赖)
try:
    from oms.reporter import REPORTER
except ImportError:
    class DummyReporter:
        async def push_report(self, title: str, content: str):
            logging.critical(f"?? [缺省推送通道] {title} - {content}")
    REPORTER = DummyReporter()

logger = logging.getLogger("CyberHunter.RiskControl")
logger.setLevel(logging.INFO)


# ==========================================
# 1. 战备状态机 (Risk Level Machine)
# ==========================================
@unique
class RiskLevel(Enum):
    """
    五级战备防卫状态机 (DEFCON Level)
    复刻了美军国防战备状态机制。层级越低，危险度越高，系统权限锁定越死。
    """
    DEFCON_5 = 5  # ?? 正常状态 (Normal): 市场流动性充裕，AI 策略全功率运转，自由开仓。
    DEFCON_4 = 4  # ?? 局部震荡 (Elevated): 波动率上升，只允许减仓或卖出，系统降低杠杆暴露。
    DEFCON_3 = 3  # ?? 禁止开仓 (High): 策略出现连续亏损或失效，冻结 OMS 买入接口，持仓继续巡航。
    DEFCON_2 = 2  # ?? 强行清仓 (Severe): 市场流动性危机（如千股跌停），放弃所有逻辑，一键市价清仓。
    DEFCON_1 = 1  # ?? 物理锁死 (Critical): 账户触及毁灭性回撤，彻底切断交易所网关，人工介入前不可解冻。


class GlobalRiskController:
    """
    全局风控中枢
    负责账户级 VaR 审查、胖手指拦截、微观流动性嗅探与连续亏损阻断。
    """

    def __init__(self):
        # ----------------------------------------
        # 风控红线参数初始化 (Risk Parameters)
        # ----------------------------------------
        # 防御性读取：如果配置中心未显式定义，则赋予极其严苛的默认底线
        
        # 每日最大容忍回撤 (例如 -8%)。一旦触及，直接判定为模型失效或黑天鹅，执行 DEFCON_1。
        self.KILL_SWITCH_DAILY_LOSS_LIMIT = getattr(GLOBAL_CONFIG, "KILL_SWITCH_DAILY_LOSS_LIMIT", -0.08)
        
        # 市场恐慌阈值：全市场跌幅超过 9.8% 的股票数量。超过300只视为流动性枯竭 (千股跌停前兆)。
        self.MARKET_PANIC_THRESHOLD = getattr(GLOBAL_CONFIG, "MARKET_PANIC_THRESHOLD", 300)
        # 连亏断路器：策略连续割肉平仓的次数。达到上限说明因子已完全失效。
        self.MAX_CONSECUTIVE_LOSSES = getattr(GLOBAL_CONFIG, "MAX_CONSECUTIVE_LOSSES", 5)
        # 单笔在险价值限制 (Value at Risk Limit)
        self.MAX_VAR_LIMIT = getattr(GLOBAL_CONFIG, "MAX_VAR_LIMIT", 0.03)
        # 总资产基盘
        self.INITIAL_CAPITAL = getattr(GLOBAL_CONFIG, "INITIAL_CAPITAL", 10_000_000.0)
        # ----------------------------------------
        # 运行时内存状态 (Runtime Memory)
        # ----------------------------------------
        self.current_defcon: RiskLevel = RiskLevel.DEFCON_5
        self.consecutive_losses: int = 0  # 连亏计数器
        self._daily_reset_scheduled = False
        logger.info(f"??? 风控断路器就绪，当前安全级别: {self.current_defcon.name}")

    def _escalate_defcon(self, target_level: RiskLevel, reason: str) -> None:
        """
        不可逆的战备升级通道 (Defcon Escalation)
        一旦风控等级被调低（危险升级），在当日收盘或人工重启前，程序无权自动恢复。
        """
        # 数字越小，危险度越高。仅允许向更危险的级别单向跃迁。
        if target_level.value < self.current_defcon.value:
            old_level = self.current_defcon
            self.current_defcon = target_level
            
            msg = (
                f"?? [风控中枢权限剥夺] 系统战备状态跃迁!\n"
                f"跃迁轨迹: {old_level.name} ?? {target_level.name}\n"
                f"触发原因: {reason}\n"
                f"系统响应: OMS开仓接口已被物理冻结。"
            )
            logger.critical(msg)
            
            # 使用事件总线广播全域恐慌事件，通知所有子模块停火
            BROKER.publish(topic="RISK_ALERT", payload={"level": target_level.name, "reason": reason})

    def update_trade_result(self, pnl_pct: float) -> None:
        """
        接收 OMS 传回的平仓结果，维护连亏断路器。
        （此接口供 OMS.TRADE_FINALIZED 订阅回调时使用）
        """
        if pnl_pct < 0:
            self.consecutive_losses += 1
            logger.warning(f"风控雷达: 策略遭遇亏损退场。当前连续亏损次数: {self.consecutive_losses}")
            
            # 检查连亏熔断红线
            if self.consecutive_losses >= self.MAX_CONSECUTIVE_LOSSES:
                self._escalate_defcon(
                    RiskLevel.DEFCON_3, 
                    reason=f"触发连亏断路器！当前连续亏损次数({self.consecutive_losses}) 达到阈值。说明当前市场生态已克制本系统Alpha基因。"
                )
        else:
            if self.consecutive_losses > 0:
                logger.info(f"风控雷达: 策略盈利斩获胜局，连亏计数器安全清零。")
            self.consecutive_losses = 0

    # ==========================================
    # 2. 盘中宏观风控审计 (Macro Risk Auditing)
    # ==========================================
    async def audit_macro_risk(self, market_df: pd.DataFrame, current_pnl: float) -> None:
        """
        系统生命体征监控心跳 (Heartbeat Audit)
        由数据网关在每个 Tick 周期高频调用，负责发现全市场系统性崩盘危机。
        """
        # 1. 账户回撤绝对熔断 (Account Drawdown Kill-Switch)
        # current_pnl 是浮点比例，如 -0.09 表示亏损 9%
        if current_pnl <= self.KILL_SWITCH_DAILY_LOSS_LIMIT:
            reason = f"账户当日回撤 ({current_pnl*100:.2f}%) 触及末日按键红线 ({self.KILL_SWITCH_DAILY_LOSS_LIMIT*100:.2f}%)！"
            self._escalate_defcon(RiskLevel.DEFCON_1, reason)
            await REPORTER.push_report(title="?? 【黑色警报】系统级物理锁死", content=reason)
            return  # 已经最高级别，直接返回

        # 2. 市场流动性危机熔断 (Market Liquidity Crisis / Limit-Down Avalanche)
        if not market_df.empty and "pct_change" in market_df.columns:
            # 统计跌幅达到 9.8% 及以上的股票数量 (跌停板或准跌停)
            panic_stocks_count = len(market_df[market_df["pct_change"] <= -9.8])
            
            if panic_stocks_count >= self.MARKET_PANIC_THRESHOLD:
                reason = f"侦测到全市场存在 {panic_stocks_count} 只跌停标的！流动性雪崩危机确立！"
                # 只有在非 DEFCON_1 和 DEFCON_2 的状态下才升级
                if self.current_defcon.value > RiskLevel.DEFCON_2.value:
                    self._escalate_defcon(RiskLevel.DEFCON_2, reason)
                    await REPORTER.push_report(title="?? 【红色警报】系统性流动性危机", content=reason)
    def reset_daily_metrics(self) -> None:
      """
      每日零点由定时任务调用，重置连亏断路器等日内统计指标。
      """
      if self.consecutive_losses > 0:
          logger.info(f"风控中枢: 零点清算，重置连亏计数器 (原值: {self.consecutive_losses})。")
      self.consecutive_losses = 0
    # ==========================================
    # 3. 事前风控预检 (Pre-trade Clearance)
    # ==========================================
    def check_pre_trade_clearance(self, *args, **kwargs) -> bool:
        """
        订单放行十字转门。
        所有的子弹在射出枪膛前，必须经过此处的安检。
        兼容 OMS 传入字典 signal 或显式传入 code, price, volume 的情况。
        """
        # 适配不同格式的参数传入机制
        if len(args) == 1 and isinstance(args[0], dict):
            signal = args[0]
            code = str(signal.get("code", "000000"))
            price = float(signal.get("price", 0.0))
            # 兼容：如果系统此时还没计算具体 volume，可以基于初始资金风控上限倒推
            volume = float(signal.get("volume", (self.INITIAL_CAPITAL * 0.15) / max(price, 0.01)))
        else:
            code = kwargs.get("code") or (args[0] if len(args) > 0 else "000000")
            price = float(kwargs.get("price") or (args[1] if len(args) > 1 else 0.0))
            volume = float(kwargs.get("volume") or (args[2] if len(args) > 2 else 0.0))

        trade_value = price * volume

        # ----------------------------------------
        # 防线 A: 全局状态机拦截 (State Machine Block)
        # ----------------------------------------
        # 只要当前战备等级不是最低级 DEFCON_5(和平时期)，一律剥夺买入权限！
        if self.current_defcon != RiskLevel.DEFCON_5:
            raise RiskControlError(
                rule_name="战备状态管制",
                limit_value=RiskLevel.DEFCON_5.value,
                actual_value=self.current_defcon.value,
                detail=f"当前系统处于 {self.current_defcon.name} 状态，全局买入通道已关闭。"
            )

        # ----------------------------------------
        # 防线 B: "胖手指"交易异动拦截 (Fat Finger Block)
        # ----------------------------------------
        # 华尔街经典灾难：多输了一个零导致光大证券式乌龙指。
        # 这里硬性规定，单笔开仓资金绝对不可能超过初始总资产的 30%。
        fat_finger_limit = self.INITIAL_CAPITAL * 0.30
        if trade_value > fat_finger_limit:
            raise RiskControlError(
                rule_name="胖手指乌龙指防护",
                limit_value=fat_finger_limit,
                actual_value=trade_value,
                detail=f"指令金额 ({trade_value:,.2f}) 大于单笔极值安全带 ({fat_finger_limit:,.2f})，判定为异常生成指令！"
            )

        # ----------------------------------------
        # 防线 C: 简易在险价值审计 (Simplified VaR Audit)
        # ----------------------------------------
        # 我们假设标的物存在日内最大下行极值 (如A股跌停 10%)。
        # 评估这笔交易一旦买入即吃跌停，对总资金的杀伤力。
        assumed_worst_case_drop = 0.10  # 假设最坏下跌幅度为 10%
        potential_loss = trade_value * assumed_worst_case_drop
        potential_loss_ratio = potential_loss / self.INITIAL_CAPITAL

        if potential_loss_ratio > self.MAX_VAR_LIMIT:
            raise RiskControlError(
                rule_name="系统在险价值(VaR)限制",
                limit_value=self.MAX_VAR_LIMIT,
                actual_value=potential_loss_ratio,
                detail=f"该笔交易一旦穿仓，回撤风险({potential_loss_ratio*100:.2f}%) 将击穿 VaR 容忍极限 ({self.MAX_VAR_LIMIT*100:.2f}%)。"
            )

        # 全线通过，盖章放行
        return True


# ==========================================
# 实例化全局单例风控中枢
# ==========================================
# 供 OMS 等所有操作系组件 import 调用: from core.risk_control import RISK_CONTROL
RISK_CONTROL = GlobalRiskController()