# /root/cyberhunter/core/config.py
import os
from enum import Enum, unique
from dataclasses import dataclass, field
from typing import Dict, Any, List

# ==============================================================================
# 1. 领域状态机枚举 (Domain Enums)
# ==============================================================================

@unique
class OrderStatus(Enum):
    """
    订单生命周期状态机 (Order State Machine)
    定义订单从生成到终结的完整流转路径，所有下游模块必须严格遵守。
    """
    PENDING = "PENDING"     # 挂单中/待报：信号已捕获，正交由 AI 投委会辩论或风控预检
    EXECUTED = "EXECUTED"   # 已成交：订单已全部撮合成交
    REJECTED = "REJECTED"   # 已拒绝：被风控总监、AI投委会一票否决或柜台废单
    ABANDONED = "ABANDONED" # 已抛弃：盘中持仓因子恶化，系统主动提示并剥离追踪
    CLOSED = "CLOSED"       # 已关闭：盘后清算平仓或手动终结

@unique
class SignalLevel(Enum):
    """
    利维坦信号强度评级 (Leviathan Signal Strength Rating)
    用于极光战报的标准化输出，将数理统计结论翻译为直观的交易决策建议。
    """
    S_CLASS = "S级 极值异动"   # 全市场前 0.6%，多因子共振，资金形成绝对共识
    A_CLASS = "A级 强势领涨"   # 全市场前 5%，具备独立 Alpha，板块领头羊
    B_CLASS = "B级 温和跟涨"   # 温和放量，随板块波动，后排跟风，吃溢价
    C_CLASS = "C级 随波逐流"   # 与大盘同步波动，无显著独立行情，建议观望
    D_CLASS = "D级 绝对弱势"   # 资金持续流出或破位下杀，触发硬性规避

class AgentRole(Enum):
    """
    多智能体角色设定 (Agent Role Definition)
    赋予 AI 投委会成员不同的“性格”与“使命”，提升多空辩论的对抗强度。
    """
    BULL_ASSASSIN = "多头刺客"   # 专注进攻：量价突破、微观抢筹、连板接力
    BEAR_REAPER = "空头死神"     # 专注防御：高位抛压、诱多陷阱、基本面瑕疵
    RISK_OFFICER = "风控总监"     # 绝对理性：基于数学期望与系统红线做出最终裁决

# ==============================================================================
# 2. 全局战略配置类 (Global Strategic Configuration)
# ==============================================================================

@dataclass(frozen=True)
class SystemConfig:
    """
    利维坦系统全局配置管理中枢 (Leviathan System Configuration Manager)
    采用 frozen=True 冻结实例，确保系统运行时任何进程/线程无法篡改风控底线。
    """
    BASE_DIR: str = "/root/cyberhunter"   # 项目根目录
    # ==========================================
    # A. 鉴权与第三方服务密钥 (API Credentials)
    # 优先级: 环境变量 > 默认空字符串 (防止密钥泄露)
    # ==========================================
    ZHIPU_KEY: str = field(
        default_factory=lambda: os.getenv("a13a71e2a29743da909937496726fef9.wM7tnX5GvYQZXZNI", "a13a71e2a29743da909937496726fef9.wM7tnX5GvYQZXZNI")
    )
    SERVERCHAN_KEY: str = field(
        default_factory=lambda: os.getenv("SERVERCHAN_KEY", "SCT347889Tq8GT5XhEfJOQXVsghf4bXdFW")
    )

    # ==========================================
    # B. 风控红线与资金管理 (Risk Control & Capital Management)
    # 注意：此部分是整个系统的生命线，任何越界行为直接触发物理熔断。
    # ==========================================
    INITIAL_CAPITAL: float = 1_000_000.0    # 初始模拟资金
    MAX_POSITION_PER_STOCK: float = 0.15    # 单票最大仓位 15% (防黑天鹅)
    MAX_VAR_LIMIT: float = 0.03             # 系统级单日最大容忍风险回撤 3%
    KELLY_FRACTION: float = 0.5             # 凯利公式倍数 (半凯利以平滑回撤)
    TRAILING_STOP_LOSS: float = -0.05       # 硬性止损线 (-5%)
    TAKE_PROFIT_DRAWDOWN: float = 0.03      # 移动止盈：从最高点回撤 3% 即保本离场

    # [新增] 交易摩擦与成本模型 (Transaction Cost Model)
    # 这些参数能让模拟盘的收益曲线无限逼近真实世界
    COMMISSION_RATE: float = 0.00025        # 券商佣金 (万分之2.5)
    STAMP_DUTY: float = 0.0005              # 印花税 (单边千分之0.5，仅卖出)
    DEFAULT_SLIPPAGE: float = 0.002         # 默认滑点冲击成本 (千分之2)

    # [新增] 风控熔断与断路器 (Circuit Breaker)
    # 极端行情下的拔网线逻辑
    KILL_SWITCH_DAILY_LOSS_LIMIT: float = -0.06  # 单日绝对亏损 6% 熔断
    MAX_CONSECUTIVE_LOSSES: int = 5              # 策略连续亏损 5 笔，进入冷却反思期
    MARKET_PANIC_THRESHOLD: int = 200            # 全市场跌停家数超过此值，触发流动性熔断

    # ==========================================
    # C. 数理引擎触发门槛 (Math Engine Triggers)
    # 用于过滤市场噪音，仅在统计学意义显著时释放交易信号。
    # ==========================================
    TRIGGER_Z_SCORE: float = 2.0      # 横截面 Z-Score 准入底线 (全场前 2.2%)
    TRIGGER_HURST: float = 0.52       # Hurst 趋势动量底线 (>0.5 为趋势确立)

    # [新增] 极值缩尾处理参数 (Winsorization)
    WINSORIZE_LIMITS: tuple = (0.01, 0.99)  # 缩尾百分比，切除上下 1% 的极端妖股数据

    # ==========================================
    # D. A/B测试因子基因库 (A/B Testing Gene Pool)
    # 包含不同攻击性与防御性的多因子权重配置矩阵。
    # alpha: 剥离大盘 Beta 后的绝对收益能力权重
    # mom: 动量因子 (Momentum) 权重
    # liq: 流动性因子 (Liquidity) 权重
    # ofi: 订单流不平衡 (Order Flow Imbalance) 微观结构权重
    # threshold: 综合打分后的开火阈值
    # ==========================================
    GENE_POOL: Dict = field(default_factory=lambda: {
        "CHAMPION": {
            "weights": {"alpha": 0.3, "mom": 0.3, "liq": 0.2, "ofi": 0.2},
            "threshold": 80.0, "desc": "主力均衡型基因 v1.0"
        },
        "CHALLENGER": {
            "weights": {"alpha": 0.45, "mom": 0.35, "liq": 0.1, "ofi": 0.1},
            "threshold": 85.0, "desc": "激进型 Alpha 捕捉实验基因 v2.1-beta"
        }
    })

    # ==========================================
    # E. 数据源路由与接入矩阵 (Data Feed Routing Matrix)
    # 明确实盘与模拟的数据通路，是实现终极无人值守的关键。
    # ==========================================
    DATA_FEED_ROUTING: List[str] = field(default_factory=lambda: ["MINI_QMT", "TICKFLOW", "TUSHARE", "EASTMONEY", "TENCENT", "SINA", "BAOSTOCK"])
    TUSHARE_TOKEN: str = field(default_factory=lambda: os.getenv("TUSHARE_TOKEN", "327586faaff9823f98c7191ef75160a4feaee78b0b58558458eb9552"))
    POLLING_INTERVAL: int = 460               # 全市场扫描频率 (秒)
    SECTOR_FLOW_LOOKBACK: int = 5            # 板块水床效应回溯周期 (Tick数)
    MINI_QMT_ENABLE: bool = False            # MiniQMT 实盘执行通道开关
    L2_ENABLE: bool = False                  # Level-2 极速行情接口开关
    # ==========================================
    # [补丁] TickFlow 数据源配置 (Starter 订阅)
    # ==========================================
    TICKFLOW_ENABLE: bool = True                # TickFlow 数据源开关
    TICKFLOW_API_KEY: str = "tk_f6de312169c64b68ac40c0949788f74d"  # 从 tickflow.org 控制台获取
    TICKFLOW_MODE: str = "STARTER"              # 订阅模式: STARTER / PRO / EXPERT

    # ==========================================
    # [补丁] MiniQMT 第一数据源配置 (预留)
    # ==========================================
    # 如何开启 MiniQMT：
    # 1. 联系券商（国金、中泰等）开通 QMT 量化权限
    # 2. 下载并安装 MiniQMT 极简客户端
    # 3. 将下方 MINI_QMT_ENABLE 改为 True
    # 4. 填写 MINI_QMT_PATH 和 MINI_QMT_ACCOUNT
    # 5. 系统启动后会自动通过 xtquant 接口接收实时行情
    MINI_QMT_ENABLE: bool = False               # MiniQMT 第一数据源开关
    MINI_QMT_PATH: str = r"D:\qmt\userdata_mini" # QMT 客户端 userdata_mini 目录路径
    MINI_QMT_ACCOUNT: str = "88888888"          # 资金账号
    MINI_QMT_PORT: int = 25000                  # XtQuant 默认交互端口
    # [新增] 数据生命周期管理 (Data Retention Policy)
    # 防止硬盘被无限制膨胀的日志撑爆
    DB_TICK_RETENTION_DAYS: int = 3          # 高频Tick数据仅保留 3 天
    DB_SIGNAL_RETENTION_DAYS: int = 30       # 交易信号与战报保留 30 天用于回测

    # ==========================================
    # F. 多智能体网络配置 (Multi-Agent Network Config)
    # 控制大模型的“理智度”与“攻击性”
    # ==========================================
    LLM_MODEL: str = "glm-4"                 # 默认使用的大模型
    LLM_TEMPERATURE: float = 0.3             # 模型温度，越低越保守，越高越有想象力
    MAX_CONCURRENT_AGENTS: int = 5           # AI 并发信号量限制 (防止 API QPS 超限)
    AGENT_RETRY_TIMES: int = 3               # API 指数退避重试次数

    # ==========================================
    # G. 战报与视觉美学配置 (Report & Aesthetics)
    # 用于极光战报的标准化输出
    # ==========================================
    REPORT_GLOSSARY: str = (
        "\n" + "—" * 20 + "\n"
        "📖 猎手词典 (Leviathan Glossary)：\n"
        "1. Z-Score: 偏离度，反映当前价格是否偏离均值达到“妖股”临界点。>2.0 为强烈信号。\n"
        "2. Hurst: 持久性，>0.5 代表趋势具备自我强化特征，非随机波动；<0.5 严防“织布机”诱多陷阱。\n"
        "3. OFI: 订单流失衡拟合。正值代表主力真实吃单力度强；负值代表上方压单沉重或主力对倒出货。\n"
        "4. VaR: 风险价值，系统基于历史模拟为您拦截的单笔最大潜在回撤。"
    )

    def __post_init__(self) -> None:
        """
        初始化后的自检断言 (Self-Validation)
        在实例化阶段完成关键风控参数的硬性约束校验，配置不合理直接阻止系统启动。
        """
        # 资金风控校验
        if self.INITIAL_CAPITAL <= 0:
            raise ValueError("风控拦截: 初始资金必须为正数。")
        if not (0.0 < self.MAX_POSITION_PER_STOCK <= 1.0):
            raise ValueError("风控拦截: 单票仓位上限配置异常，必须在 0 到 1 之间。")
        if not (0.0 < self.MAX_VAR_LIMIT < 1.0):
            raise ValueError("风控拦截: VaR限制配置异常，合理区间应在 (0, 1) 内。")
        
        # 基因库完整性与权重归一化校验
        for gene_name, gene_params in self.GENE_POOL.items():
            required_factors = {"alpha", "mom", "liq", "ofi"}
            if not required_factors.issubset(gene_params["weights"].keys()):
                raise KeyError(f"基因组 {gene_name} 缺失必要因子权重。")
            total_weight = sum(gene_params["weights"][f] for f in required_factors)
            if abs(total_weight - 1.0) > 1e-5:
                raise ValueError(f"基因组 {gene_name} 的因子权重之和必须等于 1.0。")

# ==============================================================================
# 全局单例配置对象导出
# ==============================================================================
CONFIG = SystemConfig()