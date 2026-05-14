# -*- coding: utf-8 -*-
"""
CyberHunter (赛博猎手) 工业级A股量化交易系统
核心模块: oms/execution.py
模块功能: 订单执行与状态机管理引擎 (Order Management System)
OMS架构师备注: 
OMS 处于量化飞轮的最终端。它接收高频投委会的信号，将其兑换为真实的持仓（或虚拟盘记录）。
在这个模块中，我们拒绝任何“市价单”的幻觉，强制引入基于流动性因子的动态滑点计算；
在离场逻辑上，采用“右侧移动止盈”结合“左侧硬性斩仓”的双轨制，锁死系统的最大下行风险。
所有的关键风控参数均动态从 CONFIG 提取，确保盘中可调。
"""

import uuid
import json
import logging
import asyncio
from datetime import datetime
from typing import Dict, Any, Tuple
import pandas as pd

# 必须严格导入的模块
from core.config import CONFIG as GLOBAL_CONFIG, OrderStatus
from core.database import DB
from core.risk_control import RISK_CONTROL
from core.event_bus import BROKER

logger = logging.getLogger("CyberHunter.OMS")
logger.setLevel(logging.INFO)


class OrderManagementSystem:
    """
    终极订单执行器 (Order Management System)
    负责发单、动态仓位控制、滑点冲击计算与持仓巡航清洗。
    """

    def __init__(self):
        # 运行时内存：记录所有活动持仓的盘中最高价，用于计算移动止盈回撤。
        # 结构: {"trade_id": {"code": "000001", "max_price": 10.5}}
        self._active_positions_tracker: Dict[str, Dict[str, Any]] = {}
        
        logger.info("🛡️ CyberHunter OMS 订单管理中心已挂载。")

    # ==========================================
    # 功能1：基于凯利公式与滑点冲击的动态仓位管理
    # ==========================================
    def _calculate_position_size(self, confidence: float, price: float, volume_ratio: float) -> Tuple[int, float, float]:
        """
        动态仓位计算器 (Dynamic Position Sizer)
        
        【算法解析】
        1. 资金分配 = 初始资金 * 单只股票绝对上限(15%) * AI置信度(0.0~1.0)
           (改进版凯利公式：胜率越高，押注越重，但不超过单票物理风控上限)。
        2. 动态滑点 = 基础滑点(0.1%) + 流动性惩罚。
           A股中，如果 volume_ratio (量比) 极小，说明盘口挂单稀疏，买入会严重推高成本。
           量比越低，惩罚性滑点越高。
        3. A股交易单位限制：必须是 100 股 (一手) 的整数倍，向下取整，防止资金超限。
        """
        if price <= 0.0 or confidence <= 0.0:
            return 0, 0.0, 0.0

        # 计算滑点冲击 (Slippage Impact)
        base_slippage = 0.001  # 千分之一基础印花/佣金/滑点折损
        liquidity_penalty = 0.0
        
        if volume_ratio < 1.0:
            # 量比小于1表示缩量，买入冲击成本呈线性放大，最高惩罚加点 0.5%
            liquidity_penalty = min(0.005, (1.0 - volume_ratio) * 0.005)
            
        total_slippage = base_slippage + liquidity_penalty
        
        # 真实的买入成交均价 (被滑点推高)
        execution_price = price * (1.0 + total_slippage)

        # 提取全局配置中的资金上限约束
        initial_capital = getattr(CONFIG, "INITIAL_CAPITAL", 10_000_000.0)
        max_pos_ratio = getattr(CONFIG, "MAX_POSITION_PER_STOCK", 0.15)
        
        # 基于风控上限的资金分配
        max_cash_allowed = initial_capital * max_pos_ratio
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
        【流水线动作】: 提取参数 -> 弹药装填计算 -> 风控拦截 -> DB记账 -> 广播结果
        """
        code = str(signal.get("code", ""))
        name = str(signal.get("name", "Unknown"))
        confidence = float(signal.get("cro_confidence", 0.0))
        current_price = float(signal.get("price", 0.0))
        volume_ratio = float(signal.get("volume_ratio", 1.0))
        
        if not code or current_price <= 0.0:
            logger.error(f"OMS 拒绝执行 [{code}]: 信号负载中缺少实时有效价格或代码。")
            return

        logger.info(f"⚡ [OMS 执行流] 准备介入 {name}({code})，AI 置信度 {confidence:.2f}")

        # ----------------------------------------
        # 1. 计算建仓规模与真实滑点成本
        # ----------------------------------------
        shares_to_buy, exec_price, slippage = self._calculate_position_size(
            confidence=confidence, 
            price=current_price, 
            volume_ratio=volume_ratio
        )
        
        if shares_to_buy == 0:
            logger.warning(f"⚠️ [OMS 异常] 标的 {name}({code}) 计算建仓股数为0，放弃该信号。")
            return

        # ----------------------------------------
        # 2. 交易前物理风控预检 (Pre-trade Risk Clearance)
        # ----------------------------------------
        try:
            # 必须严格传递独立参数：code, price, volume
            passed = RISK_CONTROL.check_pre_trade_clearance(code, exec_price, shares_to_buy)
            if not passed:
                logger.warning(f"🚫 [风控拦截] 标的 {name}({code}) 未通过盘前风控豁免校验。")
                return
        except Exception as e:
            logger.warning(f"🚫 [风控熔断] 强行阻断开仓指令: {e}")
            return

        # ----------------------------------------
        # 3. 模拟下单与数据库持久化
        # ----------------------------------------
        trade_id = f"TRD-{uuid.uuid4().hex[:10].upper()}"
        today_str = datetime.now().strftime("%Y-%m-%d")
        
        agent_log = signal.get("committee_log", "无日志")
        risk_snapshot = json.dumps({"confidence": confidence, "vol_ratio": volume_ratio})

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
            
            # 同步更新内存追踪器，以供盘中移动止盈计算使用
            self._active_positions_tracker[trade_id] = {
                "code": code,
                "name": name,
                "max_price": exec_price,
                "buy_price": exec_price,
                "volume": shares_to_buy
            }
            
            logger.info(f"✅ [OMS 建仓成功] 订单: {trade_id} | 买入: {shares_to_buy}股 | 均价: {exec_price:.2f}")
            
            # ----------------------------------------
            # 4. 广播成交回报 (Trade Finalized)
            # ----------------------------------------
            # 严格遵循规定，仅传递 topic 和 payload
            BROKER.publish(
                topic="OMS.TRADE_FINALIZED", 
                payload={"trade_id": trade_id, "code": code, "action": "OPEN", "price": exec_price}
            )

        except Exception as e:
            logger.critical(f"💥 [OMS 致命错误] 订单入库失败: {e}")

    # ==========================================
    # 功能3：持仓巡航与动态离场 (Position Auditing)
    # ==========================================
    async def audit_positions(self, market_df: pd.DataFrame) -> None:
        """
        全景持仓雷达扫描。
        计算动态回撤，执行右侧移动止盈与左侧硬性斩仓。
        止盈/止损参数均从全局配置中心动态抽取。
        """
        if market_df.empty:
            return

        portfolio_df = await DB.get_active_portfolio()
        # [补丁] 兼容数据库接口，确保数据格式统一
        if hasattr(portfolio_df, 'empty') and not portfolio_df.empty:
            # 如果是 DataFrame，确保列名统一
            if 'trade_id' not in portfolio_df.columns and len(portfolio_df) > 0:
                logger.warning("数据库返回格式异常，跳过本次持仓审计")
                return
        elif isinstance(portfolio_df, list):
            # 如果是列表，转换为 DataFrame
            if len(portfolio_df) == 0:
                return
            portfolio_df = pd.DataFrame(portfolio_df)
        else:
            return
        if portfolio_df.empty:
            return

        # 动态提取系统的离场阈值，拒绝硬编码
        take_profit_dd = getattr(CONFIG, "TAKE_PROFIT_DRAWDOWN", 0.03)  # 默认回撤3%
        stop_loss_pct = getattr(CONFIG, "TRAILING_STOP_LOSS", -0.05)    # 默认亏损5%

        # 遍历在途底仓
        if portfolio_df is None or (hasattr(portfolio_df, 'empty') and portfolio_df.empty):
            return
        for _, pos in portfolio_df.iterrows():
            trade_id = str(pos.get("trade_id"))
            code = str(pos.get("code"))
            buy_price = float(pos.get("buy_price", 0.0))
            
            # 在最新切片中匹配价格
            market_row = market_df[market_df["code"] == code]
            if market_row.empty:
                continue
                
            current_price = float(market_row.iloc[0].get("close", 0.0))
            if current_price <= 0.0:
                continue

            # 内存状态提取与最高价修饰
            if trade_id not in self._active_positions_tracker:
                self._active_positions_tracker[trade_id] = {
                    "code": code,
                    "max_price": current_price,
                    "buy_price": buy_price
                }
            
            tracker = self._active_positions_tracker[trade_id]
            
            if current_price > tracker["max_price"]:
                tracker["max_price"] = current_price

            # 计算各项盈亏与回撤风控比
            current_pnl_pct = (current_price - buy_price) / buy_price
            drawdown_from_peak = (tracker["max_price"] - current_price) / tracker["max_price"]

            exit_reason = None
            sell_price = current_price

            # 【决断 1】 移动守护止盈
            # 获利状态下，从最高点回落超过阈值触发
            if current_pnl_pct > 0.01 and drawdown_from_peak >= take_profit_dd:
                exit_reason = f"守护止盈 (高点回撤 {drawdown_from_peak*100:.1f}%)"
                
            # 【决断 2】 硬性物理斩仓
            # 跌破建仓成本线的极致容忍限度，无条件投降抛售
            elif current_pnl_pct <= stop_loss_pct:
                exit_reason = f"硬性斩仓 (深度套牢 {current_pnl_pct*100:.1f}%)"

            if exit_reason:
                logger.info(f"🔫 [OMS 清算] 订单 {trade_id} 触发离场: {exit_reason} | 卖出价: {sell_price:.2f}")
                
                # 状态库更新
                update_sql = """
                    UPDATE portfolio 
                    SET status = ?, sell_price = ?, pnl_pct = ? 
                    WHERE trade_id = ?
                """
                await DB.execute_write(update_sql, (OrderStatus.CLOSED.value, sell_price, current_pnl_pct, trade_id))
                
                # 内存抹除
                self._active_positions_tracker.pop(trade_id, None)
                
                # 发布平仓回执，通知风控中心释放仓位及核算连亏计数器
                BROKER.publish(
                    topic="OMS.TRADE_FINALIZED", 
                    payload={"trade_id": trade_id, "code": code, "action": "CLOSE", "pnl": current_pnl_pct}
                )

    # ==========================================
    # 功能4：幽灵订单清洗 (Ghost Order Sweeper)
    # ==========================================
    async def recover_orphaned_orders(self) -> None:
        """
        重启后的幽灵废单大清洗。
        扫描上一次因系统断电等原因卡死在 PENDING 状态的委托单，将其批量作废。
        防止旧日历的单据导致新交易日的可用资金被虚假锁死。
        """
        sql = "UPDATE portfolio SET status = ? WHERE status = ?"
        try:
            await DB.execute_write(sql, (OrderStatus.REJECTED.value, OrderStatus.PENDING.value))
            logger.info("🧹 [OMS 扫地僧] 幽灵订单清洗完毕，历史未决挂单已全部强行废止。")
        except Exception as e:
            logger.error(f"幽灵订单清理失败: {e}")


# ==========================================
# 实例化全局单例OMS
# ==========================================
OMS = OrderManagementSystem()




























































































































































































































































































































