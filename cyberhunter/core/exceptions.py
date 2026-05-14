# -*- coding: utf-8 -*-
"""
CyberHunter (赛博猎手) 工业级A股量化交易系统
核心模块: oms/execution.py
模块功能: 订单执行与状态机管理引擎 (Order Management System)
OMS架构师备注: 
OMS 处于量化飞轮的最终端。它接收高频投委会的信号，将其兑换为真实的持仓（或虚拟盘记录）。
在这个模块中，我们拒绝任何“市价单”的幻觉，强制引入基于流动性因子的动态滑点计算；
在离场逻辑上，采用“右侧移动止盈”结合“左侧硬性斩仓”的双轨制，锁死系统的最大下行风险。
"""

import uuid
import json
import logging
import asyncio
from datetime import datetime
from typing import Dict, Any, Tuple, Optional
import pandas as pd
class CyberHunterBaseException(Exception):
    """
    赛博猎手全域异常基类
    所有系统自定义异常必须继承自此类，以确保具备统一的链路追踪能力。
    """
    def __init__(self, message: str, context: Optional[Dict[str, Any]] = None):
        super().__init__(message)
        self.trace_id: str = f"CH-{uuid.uuid4().hex.upper()[:12]}"
        self.timestamp: datetime = datetime.now()
        self.message: str = message
        self.context: Dict[str, Any] = context or {}

    def __str__(self) -> str:
        return (
            f"[{self.timestamp.strftime('%H:%M:%S.%f')}] "
            f"[{self.trace_id}] "
            f"{self.__class__.__name__}: {self.message}"
        )

# 引入核心配置与底层基建
from core.config import CONFIG as GLOBAL_CONFIG, OrderStatus
# 为了严格贴合规范，我们给 GLOBAL_CONFIG 起个别名 CONFIG
CONFIG = GLOBAL_CONFIG


# 防御性导入风控模块：由于分布式开发可能导致风控模块尚未就绪，
# 提供一个降级 Dummy 实现，以确保 OMS 可以独立进行单元测试。

logger = logging.getLogger("CyberHunter.OMS")
logger.setLevel(logging.INFO)


class OrderManagementSystem:
    """
    终极订单执行器 (Order Management System)
    负责发单、动态仓位控制、滑点冲击计算与持仓巡航清洗。
    """

    def __init__(self):
        # 系统止损止盈参数：必须服从 core/config.py 的绝对指挥
        self.TAKE_PROFIT_DRAWDOWN = CONFIG.TAKE_PROFIT_DRAWDOWN
        self.TRAILING_STOP_LOSS = CONFIG.TRAILING_STOP_LOSS
        
        # 运行时内存：记录所有活动持仓的盘中最高价，用于计算移动止盈回撤。
        # 结构: {"trade_id": {"code": "000001", "max_price": 10.5}}
        self._active_positions_tracker: Dict[str, Dict[str, Any]] = {}
        
        logger.info("🛡️ CyberHunter OMS 订单管理中心已挂载。")

    # ==========================================
    # 功能1：基于凯利公式与滑点冲击的动态仓位管理
    # ==========================================
    def _calculate_position_size(self, confidence: float, price: float, volume_ratio: float = 1.0) -> Tuple[int, float, float]:
        """
        动态仓位计算器 (Dynamic Position Sizer)
        
        【算法解析】
        1. 资金分配 = 初始资金 * 单只股票绝对上限(15%) * AI置信度(0.8~1.0)
           (改进版凯利公式：胜率越高，押注越重，但不超过单票物理风控上限)。
        2. 动态滑点 = 基础滑点(0.1%) + 流动性惩罚。
           A股中，如果 volume_ratio (量比) 极小，说明盘口极其挂单稀疏，吃货会严重推高成本。
           量比越低，惩罚性滑点越高，最高惩罚 0.5%。
        3. A股交易单位限制：必须是 100 股 (一手) 的整数倍，这里使用向下取整，防止资金超限。
        """
        # 防止无效价格或负数置信度导致灾难
        if price <= 0.0 or confidence <= 0.0:
            return 0, 0.0, 0.0

        # 计算滑点冲击 (Slippage Impact)
        base_slippage = 0.001  # 千分之一基础印花/佣金/滑点折损
        liquidity_penalty = 0.0
        if volume_ratio < 1.0:
            # 量比小于1表示缩量，买入冲击成本呈线性放大
            liquidity_penalty = min(0.005, (1.0 - volume_ratio) * 0.003)
            
        total_slippage = base_slippage + liquidity_penalty
        
        # 真实的买入成交均价 (被滑点推高)
        execution_price = price * (1.0 + total_slippage)

        # 基于风控上限的资金分配
        max_cash_allowed = CONFIG.INITIAL_CAPITAL * CONFIG.MAX_POSITION_PER_STOCK
        target_cash_allocation = max_cash_allowed * confidence
        
        # 计算理论股数
        theoretical_shares = target_cash_allocation / execution_price
        
        # 强制格式化为A股交易单位 (整百向下取整)
        actual_shares = int(theoretical_shares // 100) * 100
        
        return actual_shares, execution_price, total_slippage

    # ==========================================
    # 功能2：核心买入流水线 (Signal -> Order -> Execution)
    # ==========================================
    async def handle_signal(self, signal: Dict[str, Any]) -> None:
        """
        接收并处理 QUANT_SIGNAL，执行风控预检及下单闭环。
        【流水线动作】: 提取信号 -> 风控拦截 -> 弹药装填计算 -> DB记账 -> 广播结果
        """
        code = signal.get("code")
        name = signal.get("name")
        confidence = float(signal.get("cro_confidence", 0.0))
        # 防御性读取：上游若未传送最新价和量比，OMS 必须拒绝盲目前进
        current_price = float(signal.get("price", 0.0))
        volume_ratio = float(signal.get("volume_ratio", 1.0))
        
        if current_price <= 0.0:
            logger.error(f"OMS 拒绝执行 [{code}]: 信号负载中缺少实时有效价格。")
            return

        logger.info(f"⚡ [OMS 执行流] 收到指令，准备介入 {name}({code})，置信度 {confidence:.2f}")

        # ----------------------------------------
        # 1. 交易前风控预检 (Pre-trade Risk Clearance)
        # ----------------------------------------
        # 若风控不通过（例如可用资金不足、当日已买过该股），风控模块会抛出异常或返回 False
        try:
            passed = RISK_CONTROL.check_pre_trade_clearance(code, current_price, shares_to_buy)
            if not passed:
                logger.warning(f"🚫 [风控拦截] 标的 {name}({code}) 未通过盘前风控豁免校验。")
                return
        except RiskControlError as e:
            logger.warning(f"🚫 [风控熔断] 拒绝开仓: {e}")
            return

        # ----------------------------------------
        # 2. 计算建仓规模与滑点
        # ----------------------------------------
        shares_to_buy, exec_price, slippage = self._calculate_position_size(
            confidence=confidence, 
            price=current_price, 
            volume_ratio=volume_ratio
        )
        
        if shares_to_buy == 0:
            logger.warning(f"⚠️ [OMS 异常] 标的 {name}({code}) 计算建仓股数为0，资金可能已枯竭。")
            return

        # ----------------------------------------
        # 3. 生成独立订单与数据库持久化
        # ----------------------------------------
        trade_id = f"TRD-{uuid.uuid4().hex[:10].upper()}"
        today_str = datetime.now().strftime("%Y-%m-%d")
        
        # 打包 AI 投委会的辩论逻辑以便盘后审计
        agent_log = signal.get("committee_log", "无投委会辩论记录")
        risk_snapshot = json.dumps({"confidence": confidence, "vol_ratio": volume_ratio})

        # 构建标准的 SQL 插入语句
        sql = """
            INSERT INTO portfolio 
            (trade_id, date, code, name, buy_price, volume, slippage, status, pnl_pct, agent_log, risk_snapshot) 
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """
        params = (
            trade_id, today_str, code, name, 
            exec_price, shares_to_buy, slippage, 
            OrderStatus.EXECUTED.value, 0.0, agent_log, risk_snapshot
        )

        try:
            await DB.execute_write(sql, params)
            
            # 同步更新内存追踪器，用于盘中移动止盈计算
            self._active_positions_tracker[trade_id] = {
                "code": code,
                "name": name,
                "max_price": exec_price,  # 初始最高价即为买入价
                "buy_price": exec_price,
                "volume": shares_to_buy
            }
            
            logger.info(
                f"✅ [OMS 建仓成功] 订单号: {trade_id} | 标的: {name} | "
                f"买入: {shares_to_buy}股 | 均价(含滑点): {exec_price:.2f} | 动用资金: {shares_to_buy * exec_price:,.2f}"
            )
            
            # ----------------------------------------
            # 4. 广播成交回报 (Trade Finalized)
            # ----------------------------------------
            BROKER.publish(
                topic="QUANT_SIGNAL", 
                payload=signal_payload
            )

        except DatabaseError as e:
            logger.critical(f"💥 [OMS 致命错误] 订单持久化失败，系统持仓账本发生不可逆撕裂: {e}")

    # ==========================================
    # 功能3：持仓巡航与动态离场 (Position Auditing)
    # ==========================================
    async def audit_positions(self, market_df: pd.DataFrame) -> None:
        """
        全景持仓扫描雷达
        负责计算动态回撤，执行右侧移动止盈与左侧硬性斩仓。
        :param market_df: 当前最新的全市场行情切片 (由 data/feed.py 提供)
        """
        if market_df.empty:
            return

        # 从数据库提取所有在途活动持仓
        portfolio_df = await DB.get_active_portfolio()
        if portfolio_df.empty:
            return

        # 遍历每一笔独立订单
        for _, pos in portfolio_df.iterrows():
            trade_id = str(pos.get("trade_id"))
            code = str(pos.get("code"))
            buy_price = float(pos.get("buy_price", 0.0))
            
            # 尝试在最新的行情切片中找到这只股票的最新价
            market_row = market_df[market_df["code"] == code]
            if market_row.empty:
                continue
                
            current_price = float(market_row.iloc[0].get("close", 0.0))
            if current_price <= 0.0:
                continue

            # 从内存追踪器中提取状态。如果重启了系统，字典中没有该订单，则重新初始化
            if trade_id not in self._active_positions_tracker:
                self._active_positions_tracker[trade_id] = {
                    "code": code,
                    "max_price": current_price, # 假定当前价为阶段最高点
                    "buy_price": buy_price
                }
            
            tracker = self._active_positions_tracker[trade_id]
            
            # 实时更新该持仓的历史最高触顶价格
            if current_price > tracker["max_price"]:
                tracker["max_price"] = current_price

            # 计算各项风控比例
            # 当前绝对盈亏比例
            current_pnl_pct = (current_price - buy_price) / buy_price
            # 从最高点的回撤比例 (注意：正数表示跌幅)
            drawdown_from_peak = (tracker["max_price"] - current_price) / tracker["max_price"]

            # ========================================
            # 离场决断树 (Exit Decision Tree)
            # ========================================
            exit_reason = None
            sell_price = current_price # 忽略卖出滑点，实盘需再次计算

            # 1. 移动止盈 (Trailing Take Profit)
            # 只有当持仓已经处于盈利状态(>0)，且从最高点回落超过 3% 时，才触发保护性获利了结
            if current_pnl_pct > 0.01 and drawdown_from_peak >= self.TAKE_PROFIT_DRAWDOWN:
                exit_reason = f"守护止盈 (高点回撤 {drawdown_from_peak*100:.1f}%)"
                
            # 2. 硬性斩仓 (Hard Stop Loss)
            # 如果建仓失败，价格持续下挫跌破买入价 5%，无需任何理由，断臂求生
            elif current_pnl_pct <= self.TRAILING_STOP_LOSS:
                exit_reason = f"硬性斩仓 (深度套牢 {current_pnl_pct*100:.1f}%)"

            # 执行离场
            if exit_reason:
                logger.info(f"🔫 [OMS 清算指令] 订单 {trade_id} 触发离场规则: {exit_reason} | 卖出价: {sell_price:.2f}")
                
                # 更新数据库状态
                update_sql = """
                    UPDATE portfolio 
                    SET status = ?, sell_price = ?, pnl_pct = ? 
                    WHERE trade_id = ?
                """
                # 执行异步写库
                await DB.execute_write(update_sql, (OrderStatus.CLOSED.value, sell_price, current_pnl_pct, trade_id))
                
                # 清除内存追踪
                self._active_positions_tracker.pop(trade_id, None)
                
                # 广播平仓事件
                await BROKER.publish(
                    topic="OMS.TRADE_FINALIZED", 
                    payload={"trade_id": trade_id, "code": code, "action": "CLOSE", "pnl": current_pnl_pct}
                )
               

    # ==========================================
    # 功能4：幽灵订单清洗 (Ghost Order Sweeper)
    # ==========================================
    async def recover_orphaned_orders(self) -> None:
        """
        重启后的幽灵订单大清洗。
        如果在发生网络灾难或断电关机前，有一批处于 PENDING (挂单未确认) 状态的废单。
        系统重启后，如果继续等待这批单子，会导致可用资金被锁死或引发幽灵成交。
        此函数在引擎启动时调用，强制将历史未决单打入冷宫 (REJECTED)。
        """
        sql = "UPDATE portfolio SET status = ? WHERE status = ?"
        try:
            await DB.execute_write(sql, (OrderStatus.REJECTED.value, OrderStatus.PENDING.value))
            logger.info("🧹 [OMS 扫地僧] 幽灵订单清理完毕。历史未决挂单已全部强行废弃。")
        except DatabaseError as e:
            logger.error(f"幽灵订单清理失败: {e}")


# ==========================================
# 实例化全局单例OMS
# ==========================================
# 供全系统 import 调用: from oms.execution import OMS
OMS = OrderManagementSystem()
class RiskControlError(CyberHunterBaseException):
    """风控异常。当仓位越界、VaR超标或全局熔断触发时抛出。"""
    def __init__(self, rule_name: str, limit_value: float, actual_value: float, **kwargs):
        super().__init__(
            f"风控拦截 [规则: {rule_name}]: 限制 {limit_value}, 实际 {actual_value}",
            context={"rule": rule_name, "limit": limit_value, "actual": actual_value, **kwargs}
        )
class AgentNetworkError(CyberHunterBaseException):
    """AI投委会异常。当大模型API调用失败、超时或返回无法解析的JSON时抛出。"""
    def __init__(self, agent_name: str, raw_response: str, **kwargs):
        super().__init__(
            f"AI决策链故障 [节点: {agent_name}]: 无法解析投委会输出内容",
            context={"agent": agent_name, "raw_response": raw_response[:500], **kwargs}
        )
class DatabaseError(CyberHunterBaseException):
    """数据库异常。处理持久化层的故障，如连接断开、写入冲突或死锁。"""
    def __init__(self, db_op: str, target_table: str, **kwargs):
        super().__init__(f"数据库操作失败 [{db_op}]: 表 {target_table}", context={"db_op": db_op, "table": target_table, **kwargs})
class EventBusError(CyberHunterBaseException):
    """事件总线异常基类。当内核总线发生消息队列故障时抛出。"""
    def __init__(self, event_type: str, queue_depth: int):
        super().__init__(f"总线事件[{event_type}]处理异常，当前队列深度: {queue_depth}")
class BackpressureBufferOverflow(EventBusError):
    """背压缓冲区溢出。事件堆积超过 maxsize，系统开始主动丢弃非核心 Tick。"""
    def __init__(self):
        super().__init__("SYSTEM.BACKPRESSURE", 0)

class DeadLetterQueueFullError(EventBusError):
    """死信队列溢出。系统内积压的致命错误过多，必须停机检查。"""
    def __init__(self):
        super().__init__("SYSTEM.DLQ_OVERFLOW", 0)