# -*- coding: utf-8 -*-
"""
CyberHunter (赛博猎手) 工业级A股量化交易系统
辅助模块: utils/helpers.py
模块功能: 全局通用工具箱与后勤函数 (Global Utility and Helper Functions)
软件工程师备注: 
本文件提供高度内聚、低耦合的纯函数组件。
所有函数不依赖任何系统外部状态、不修改入参属性，只做数据的确定性转换。
这使得它们在单元测试中具备 100% 的可测试性。
"""

import re
import os
import uuid
import math
import pandas as pd
from datetime import datetime, time as dt_time
from typing import Union, Optional


# ==========================================
# 【函数1】 交易时段检测 (Trading Time Check)
# ==========================================
def is_trading_time(current_dt: Optional[datetime] = None) -> bool:
    """
    判断当前时间是否处于A股的连续竞价交易时段。
    包含工作日的 09:30–11:30 和 13:00–15:00。
    
    :param current_dt: 可选的 datetime 对象，如果不传则默认获取当前系统时间。
                       (设计为可传参，是为了方便进行历史回测或单元测试的时光机模拟)
    :return: bool 是否在交易时段内
    """
        # [补丁] 调试模式开关：设置环境变量 DEBUG_MODE=True 可强制绕过交易时间检查
  
    if os.getenv("DEBUG_MODE", "").lower() == "true":
        return True
    dt = current_dt or datetime.now()
    
    # 过滤周末 (0=周一, 6=周日)
    if dt.weekday() >= 5:
        return False
        
    current_time = dt.time()
    
    # 早盘连续竞价时段: 09:30:00 - 11:30:00
    morning_session = dt_time(9, 30) <= current_time <= dt_time(11, 30)
    
    # 午盘连续竞价时段: 13:00:00 - 15:00:00
    afternoon_session = dt_time(13, 0) <= current_time <= dt_time(15, 0)
    
    return morning_session or afternoon_session


# ==========================================
# 【函数2】 安全除法 (Safe Division)
# ==========================================
def safe_divide(numerator: Union[int, float], denominator: Union[int, float], default: float = 0.0) -> float:
    """
    执行安全除法，彻底消灭量化计算中最臭名昭著的 ZeroDivisionError。
    当分母为 0 或 NaN 时，平滑降级并返回预设的默认值。
    """
    # 校验分母是否为无穷大、NaN 或绝对值趋近于 0 (浮点数精度误差)
    if math.isnan(denominator) or math.isinf(denominator) or math.isclose(denominator, 0.0, abs_tol=1e-9):
        return float(default)
        
    if math.isnan(numerator):
        return float(default)
        
    try:
        return float(numerator / denominator)
    except ZeroDivisionError:
        return float(default)


# ==========================================
# 【函数3】 百分比格式化 (Percent Formatting)
# ==========================================
def format_percent(value: Union[float, int], decimals: int = 2) -> str:
    """
    将原生浮点数格式化为带符号的、直观的百分比字符串，用于极光战报等 UI 展示。
    例如: 0.0523 -> "+5.23%", -0.012 -> "-1.20%"
    
    :param value: 需要格式化的浮点数 (如涨跌幅、回撤率)
    :param decimals: 保留的小数位数，默认 2 位
    :return: str 格式化后的字符串
    """
    if value is None or pd.isna(value):
        return "0.00%"
        
    # f-string 语法中，'+' 表示强制显示正负号
    # .{}f 表示动态精度控制
    return f"{value * 100:+.{decimals}f}%"


# ==========================================
# 【函数4】 最大回撤计算 (Max Drawdown Calculation)
# ==========================================
def calculate_max_drawdown(equity_curve: Union[list, "pd.Series", "np.ndarray"]) -> float:
    """
    基于净值曲线 (Equity Curve) 计算历史最大回撤比例 (Maximum Drawdown)。
    接受列表、NumPy数组或Pandas Series作为输入。
    :return: float 最大回撤比例 (正数，例如 0.15 代表发生了 15% 的最大回撤)
    """
    if equity_curve is None:
        return 0.0
    
    # 统一转换为Pandas Series处理
    if not isinstance(equity_curve, pd.Series):
        import pandas as pd
        equity_curve = pd.Series(equity_curve)
    
    if equity_curve.empty:
        return 0.0
        
    clean_curve = equity_curve.dropna()
    if len(clean_curve) == 0:
        return 0.0

    rolling_max = clean_curve.cummax()
    drawdowns = (clean_curve - rolling_max) / rolling_max
    min_drawdown = drawdowns.min()
    
    if min_drawdown > 0 or pd.isna(min_drawdown):
        return 0.0
        
    return float(abs(min_drawdown))


# ==========================================
# 【函数5】 全局唯一订单ID生成 (Trade ID Generation)
# ==========================================
def generate_trade_id(prefix: str = "TRD") -> str:
    """
    生成一个全局唯一的、可读性强且自带时间属性的交易订单 ID。
    此 ID 可以在数据库中作为主键，防止在分布式或高并发环境下产生主键冲突。
    
    格式示例: "TRD-20260512-A1B2C3D4"
    
    :param prefix: ID 业务前缀，默认 "TRD" (Trade)
    :return: str 组装好的唯一 ID 字符串
    """
    # 提取当天的紧凑时间字符串
    date_str = datetime.now().strftime("%Y%m%d")
    
    # 生成 UUIDv4，并提取前 8 位作为防碰撞散列后缀
    # 使用 upper() 保持全大写的工业化风格
    uuid_suffix = uuid.uuid4().hex[:8].upper()
    
    return f"{prefix}-{date_str}-{uuid_suffix}"


# ==========================================
# 【函数6】 股票代码终极清洗 (Stock Code Cleansing)
# ==========================================
def clean_stock_code(code: Union[str, int]) -> str:
    """
    终极代码清洗器。
    A股的第三方数据源极其杂乱，有的带后缀 ("000001.SZ"), 有的带前缀 ("sh600519"), 
    有的甚至直接给整数 (1)。此函数会暴力剥离所有英文字母和特殊符号，
    只提取核心数字，并补全至标准的 6 位 A 股代码规范。
    
    :param code: 脏数据格式的股票代码
    :return: str 6位纯数字的标准化字符串 (如 "000001")
    """
    if pd.isna(code) or code is None:
        return "000000"
        
    code_str = str(code).strip()
    
    # 使用正则表达式，将所有非数字的字符(字母、标点符号)统统替换为空
    pure_digits = re.sub(r"[^0-9]", "", code_str)
    
    # 如果提取出的数字为空，说明输入完全非法，返回系统占位符
    if not pure_digits:
        return "000000"
        
    # A股代码标准为 6 位，不足 6 位则在左侧补 0 (例如平安银行 1 -> "000001")
    # 如果由于异常原因超过 6 位，则截取右侧最后 6 位
    cleaned_code = pure_digits.zfill(6)[-6:]
    
    return cleaned_code

# 注: 本模块为纯函数工具库，不需要实例化任何全局单例。
# 系统中的其他组件可通过 `from utils.helpers import clean_stock_code` 等方式按需导入使用。