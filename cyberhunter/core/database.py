# -*- coding: utf-8 -*-
"""
CyberHunter (赛博猎手) 工业级A股量化交易系统
核心基建: core/database.py
模块功能: 全局异步持久化引擎 (Global Async Database Engine)
架构师备注:
在高频Tick行情流或多Agent并发写单时，传统SQLite极易锁死。
本基建通过 "WAL机制 + 应用层异步排他锁" 的防御性编程设计，
彻底消灭 database is locked 异常，保障盘中海量量价信号与风控快照的安全落盘。
"""

import asyncio
import logging
import json
from typing import Dict, Any, List, Optional
import aiosqlite
import pandas as pd

# 导入全局配置与订单状态枚举
from core.config import CONFIG as GLOBAL_CONFIG, OrderStatus
from core.exceptions import DatabaseError

logger = logging.getLogger("CyberHunter.Database")
logger.setLevel(logging.INFO)

# 防御性读取：如果配置中未定义 DB_PATH，则赋予默认安全路径
DB_PATH = getattr(GLOBAL_CONFIG, "DB_PATH", "cyberhunter_master.db")


class AsyncDatabase:
    """
    异步数据库核心 (AsyncDatabase)
    采用单连接长连接模式，配合协程锁实现高并发下的安全读写。
    """

    def __init__(self, db_path: str = DB_PATH):
        self.db_path = db_path
        self._conn: Optional[aiosqlite.Connection] = None
        
        # 【防御性编程核心】: 异步写操作互斥锁
        # 为什么用锁？SQLite 本质是文件型数据库，尽管有重试机制，但在协程高频并发
        # 写入时（例如同一毫秒内多策略开仓），极大概率产生写入碰撞。
        # 此锁确保同一时刻只有一个协程在执行写事务，将并发写退化为安全的串行写。
        self.write_lock = asyncio.Lock()

    async def connect(self) -> None:
        """建立长连接并执行核心初始化"""
        if self._conn is None:
            self._conn = await aiosqlite.connect(self.db_path)
            # 设置行对象生成工厂，使得 fetch 结果可以通过列名访问
            self._conn.row_factory = aiosqlite.Row
            await self.initialize()

    async def disconnect(self) -> None:
        """安全断开数据库连接，确保缓存刷入磁盘"""
        if self._conn:
            await self._conn.close()
            self._conn = None
            logger.info("数据库连接已安全断开。")

    async def initialize(self) -> None:
        """
        初始化数据库环境与表结构
        架构师备注: 
        必须在这里开启 WAL 模式和优化同步级别。
        """
        if not self._conn:
            raise DatabaseError("initialize", "未建立数据库连接", detail="尝试在连接前初始化")

        # 【防御性编程核心】: WAL 模式与同步策略优化
        # 为什么用 WAL (Write-Ahead Logging)?
        # 传统的回滚日志 (Journal) 机制下，读写操作会相互阻塞。
        # 启用 WAL 后，写入会先追加到 .wal 文件中，读操作同时读取主库与 wal 文件。
        # 这实现了 "读不阻塞写，写不阻塞读"，极大地提升了量化系统的吞吐量。
        # synchronous=NORMAL; 在 WAL 模式下能在性能与数据安全性之间取得完美平衡。
        await self._conn.execute("PRAGMA journal_mode=WAL;")
        await self._conn.execute("PRAGMA synchronous=NORMAL;")
        
        # 执行表结构构建
        await self._create_tables()
        await self._conn.commit()
        logger.info(f"数据库环境初始化完毕，已启用 WAL 模式 (路径: {self.db_path})")

    async def _create_tables(self) -> None:
        """建表DDL执行区"""
        # 1. 核心表：被雷达标记的每一只股票 (targets)
        await self._conn.execute("""
            CREATE TABLE IF NOT EXISTS targets (
                date TEXT NOT NULL,
                code TEXT NOT NULL,
                name TEXT,
                trigger_time TEXT,
                trigger_price REAL,
                status TEXT,
                sell_price REAL,
                pnl_pct REAL,
                score REAL,
                z_total REAL,
                hurst REAL,
                alpha_z REAL,
                mom_z REAL,
                liq_z REAL,
                ofi_z REAL,
                max_price REAL,
                close_price REAL,
                PRIMARY KEY (date, code)
            );
        """)

        # 2. 核心表：虚拟交易订单持仓池 (portfolio)
        # 风控快照与AI辩论日志是盘后策略迭代的无价之宝
        await self._conn.execute("""
            CREATE TABLE IF NOT EXISTS portfolio (
                trade_id TEXT PRIMARY KEY,
                date TEXT NOT NULL,
                code TEXT NOT NULL,
                name TEXT,
                buy_price REAL,
                volume INTEGER,
                slippage REAL,
                status TEXT,
                sell_price REAL,
                pnl_pct REAL,
                agent_log TEXT,
                risk_snapshot TEXT
            );
        """)

        # 3. 核心表：记录高频评分轨迹 (score_history)
        await self._conn.execute("""
            CREATE TABLE IF NOT EXISTS score_history (
                date TEXT NOT NULL,
                code TEXT NOT NULL,
                timestamp TEXT NOT NULL,
                z_total REAL,
                score REAL,
                price REAL
            );
        """)
        # 为高频时间序列查询创建复合索引，加速盘后DataFrame拉取
        await self._conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_score_history_code_date 
            ON score_history (code, date);
        """)
        # 4. 核心表：基因进化审计表 (gene_evolution)
        await self._conn.execute("""
            CREATE TABLE IF NOT EXISTS gene_evolution (
                date TEXT PRIMARY KEY,
                winner TEXT,
                champ_ic REAL,
                champ_win REAL,
                chall_ic REAL,
                chall_win REAL,
                new_champ_json TEXT,
                new_chall_json TEXT
            );
        """)

    # ==========================================
    # 核心业务方法 (Core Business Methods)
    # ==========================================

    async def execute_write(self, sql: str, params: tuple = ()) -> None:
        """
        带锁保护的异步安全写操作基底
        所有涉及 INSERT/UPDATE/DELETE 的操作都必须走这个通道。
        """
        if not self._conn:
            await self.connect()
            
        async with self.write_lock:
            try:
                await self._conn.execute(sql, params)
                await self._conn.commit()
            except Exception as e:
                # 触发回滚并向上抛出工业级异常
                await self._conn.rollback()
                logger.error(f"写入操作失败: {e} | SQL: {sql}")
                raise DatabaseError("execute_write", "数据库写入引发异常", sql=sql, error=str(e))

    async def save_target_signal(self, payload: Dict[str, Any]) -> None:
        """
        持久化雷达标记信号 (写入 targets 表)
        采用 REPLACE 语法，确保同一天同一代码的多次触发只保留最新快照或覆盖更新。
        """
        sql = """
            REPLACE INTO targets (
                date, code, name, trigger_time, trigger_price, status, score, 
                z_total, hurst, alpha_z, mom_z, liq_z, ofi_z, max_price, close_price
            ) VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            )
        """
        params = (
            payload.get("date"),
            payload.get("code"),
            payload.get("name"),
            payload.get("trigger_time"),
            payload.get("trigger_price"),
            payload.get("status", "追踪"),
            payload.get("score", 0.0),
            payload.get("z_total", 0.0),
            payload.get("hurst", 0.0),
            payload.get("alpha_z", 0.0),
            payload.get("mom_z", 0.0),
            payload.get("liq_z", 0.0),
            payload.get("ofi_z", 0.0),
            payload.get("max_price", 0.0),
            payload.get("close_price", 0.0)
        )
        await self.execute_write(sql, params)

    async def update_order_status(self, trade_id: str, status: OrderStatus, agent_log: str = "") -> None:
        """
        更新订单状态与投委会日志
        交易订单的生命周期变更必须被严密记录。
        """
        sql = "UPDATE portfolio SET status = ?, agent_log = ? WHERE trade_id = ?"
        params = (status.value, agent_log, trade_id)
        await self.execute_write(sql, params)
        logger.debug(f"订单 [{trade_id}] 状态已安全跃迁至 -> {status.value}")

    async def log_score_trajectory(self, trajectory_data: List[Dict[str, Any]]) -> None:
        """
        批量写入高频评分轨迹 (用于盘后绘图与拟合度复盘)
        这里通过 executemany 加快海量时序数据的写入速度。
        """
        if not trajectory_data:
            return

        sql = """
            INSERT INTO score_history (date, code, timestamp, z_total, score, price)
            VALUES (?, ?, ?, ?, ?, ?)
        """
        params_list = [
            (
                item.get("date"),
                item.get("code"),
                item.get("timestamp"),
                item.get("z_total", 0.0),
                item.get("score", 0.0),
                item.get("price", 0.0)
            )
            for item in trajectory_data
        ]
        
        if not self._conn:
            await self.connect()
            
        async with self.write_lock:
            try:
                await self._conn.executemany(sql, params_list)
                await self._conn.commit()
            except Exception as e:
                await self._conn.rollback()
                raise DatabaseError("log_score_trajectory", "批量写入时序特征失败", error=str(e))

    async def get_active_portfolio(self) -> pd.DataFrame:
        """
        获取所有已执行且在持状态的底仓。
        :return: 包含持仓明细的 Pandas DataFrame（若为空则返回空DataFrame）
        """
        if not self._conn:
            return pd.DataFrame()
            
        sql = "SELECT * FROM portfolio WHERE status = ?"
        try:
            async with self._conn.execute(sql, (OrderStatus.EXECUTED.value,)) as cursor:
                rows = await cursor.fetchall()
            if not rows:
                return pd.DataFrame()
            data = [dict(row) for row in rows]
            return pd.DataFrame(data)
        except Exception as e:
            logger.error(f"查询活跃持仓失败: {e}")
            return pd.DataFrame()
    async def check_health(self) -> bool:
        """数据库健康探针：执行轻量查询验证连接与读写权限"""
        if not self._conn:
            return False
        try:
            async with self._conn.execute("SELECT 1") as cursor:
                result = await cursor.fetchone()
                return result is not None and result[0] == 1
        except Exception:
            return False
        if not self._conn:
            await self.connect()
            
        sql = "SELECT * FROM portfolio WHERE status = ?"
        # aiosqlite 不支持直接传给 pandas，因此先异步提取所有字典并构造 DataFrame
        async with self._conn.execute(sql, (OrderStatus.EXECUTED.value,)) as cursor:
            rows = await cursor.fetchall()
            
        if not rows:
            return pd.DataFrame()
            
        # 将 aiosqlite.Row 对象转化为字典列表
        data = [dict(row) for row in rows]
        df = pd.DataFrame(data)
        return df

    async def check_health(self) -> bool:
        """
        数据库健康探针 (Health Check)
        定期执行轻量级 SELECT 以验证总线到持久化层的连接是否断裂。
        """
        if not self._conn:
            return False
            
        try:
            async with self._conn.execute("SELECT 1") as cursor:
                result = await cursor.fetchone()
                return result is not None and result[0] == 1
        except Exception:
            return False

    
# ==========================================
# 实例化全局单例持久化引擎
# ==========================================
# 架构师备注: 
# 在整个工程中通过 `from core.database import DB` 引用。
# 切记在系统的生命周期入口 (如 main.py 启动时) 调用 `await DB.connect()`。
DB = AsyncDatabase()