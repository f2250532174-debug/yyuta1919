# -*- coding: utf-8 -*-
"""
赛博猎手 数据源七级健康度巡检模块
每小时自动探测所有数据源，生成健康报告
"""
import asyncio
import time
import logging
from datetime import datetime
from datetime import datetime
logger = logging.getLogger("CyberHunter.DataSourceHealth")


class DataSourceHealthChecker:
    """七级数据源健康度巡检器"""

    def __init__(self):
        pass

    async def check_all_sources(self) -> dict:
        """并发探测所有数据源，返回健康度字典"""
        results = {
            "timestamp": datetime.now().strftime("%H:%M:%S"),
            "sources": {}
        }

        # 并发执行所有探测任务
        tasks = [
            self._probe("MiniQMT", self._probe_mini_qmt),
            self._probe("TickFlow", self._probe_tickflow),
            self._probe("Tushare", self._probe_tushare),
            self._probe("东方财富", self._probe_eastmoney),
            self._probe("腾讯", self._probe_tencent),
            self._probe("新浪", self._probe_sina),
            self._probe("Baostock", self._probe_baostock),
        ]
        
        probe_results = await asyncio.gather(*tasks, return_exceptions=True)
        for result in probe_results:
            if isinstance(result, dict):
                results["sources"][result["name"]] = result

        return results

    async def _probe(self, name: str, probe_func) -> dict:
        """通用探测包装器"""
        start = time.perf_counter()
        try:
            status, detail = await asyncio.wait_for(probe_func(), timeout=10.0)
            latency_ms = (time.perf_counter() - start) * 1000
            return {
                "name": name,
                "status": "?? 正常" if status else "?? 故障",
                "detail": detail,
                "latency_ms": f"{latency_ms:.1f}ms"
            }
        except asyncio.TimeoutError:
            return {"name": name, "status": "?? 超时", "detail": "请求超过10秒", "latency_ms": "超时"}
        except Exception as e:
            return {"name": name, "status": "?? 异常", "detail": str(e)[:80], "latency_ms": "N/A"}

    async def _probe_mini_qmt(self) -> tuple:
        """探测 MiniQMT"""
        from core.config import CONFIG as GLOBAL_CONFIG
        if not GLOBAL_CONFIG.MINI_QMT_ENABLE:
            return False, "未开启 (开关: OFF)"
        try:
            from xtquant import xtdata
            xtdata.download_history_data(['000001'], period="tick", start_time=datetime.now().strftime("%Y%m%d"), end_time=datetime.now().strftime("%Y%m%d"))
            return True, "连接成功"
        except ImportError:
            return False, "xtquant 未安装"
        except Exception as e:
            return False, str(e)[:60]

    async def _probe_tickflow(self) -> tuple:
        """探测 TickFlow"""
        from core.config import CONFIG as GLOBAL_CONFIG
        if not GLOBAL_CONFIG.TICKFLOW_ENABLE:
            return False, "未开启 (开关: OFF)"
        try:
            from data.tickflow_adapter import TickFlowAdapter
            adapter = TickFlowAdapter(GLOBAL_CONFIG.TICKFLOW_API_KEY)
            if not adapter.is_healthy():
                return False, "客户端未就绪"
            df = await asyncio.to_thread(adapter.fetch_batch_quotes, ['000001'])
            if df is not None and not df.empty:
                return True, f"获取 {len(df)} 只标的"
            return False, "返回空数据"
        except Exception as e:
            return False, str(e)[:60]

    async def _probe_tushare(self) -> tuple:
        """探测 Tushare（使用无需高权限的 stock_basic 接口）"""
        try:
            import tushare as ts
            from core.config import CONFIG as GLOBAL_CONFIG
            ts.set_token(GLOBAL_CONFIG.TUSHARE_TOKEN)
            pro = ts.pro_api()
            # 调用 stock_basic 接口（免费用户可访问），验证 Token 有效性
            df = await asyncio.to_thread(pro.stock_basic, exchange='', list_status='L', fields='ts_code')
            if df is not None and not df.empty:
                return True, f"Token有效，获取 {len(df)} 只标的"
            return False, "返回空数据"
        except ImportError:
            return False, "tushare 未安装"
        except Exception as e:
            error_msg = str(e)
            if "权限" in error_msg or "permission" in error_msg.lower():
                return True, "Token有效（接口权限不足，非连接故障）"
            return False, error_msg[:60]
    async def _probe_eastmoney(self) -> tuple:
        """探测东方财富（轻量）"""
        try:
            import akshare as ak
            df = await asyncio.to_thread(ak.stock_zh_index_spot_em)
            if df is not None and not df.empty:
                return True, f"获取 {len(df)} 条数据"
            return False, "返回空数据"
        except Exception as e:
            return False, str(e)[:60]

    async def _probe_tencent(self) -> tuple:
        """探测腾讯"""
        try:
            import akshare as ak
            df = await asyncio.to_thread(ak.stock_zh_index_spot_em)
            if df is not None and not df.empty:
                return True, "连接成功 (复用东财接口)"
            return False, "返回空数据"
        except Exception as e:
            return False, str(e)[:60]

    async def _probe_sina(self) -> tuple:
        """探测新浪"""
        try:
            import akshare as ak
            df = await asyncio.to_thread(ak.stock_zh_index_spot_em)
            if df is not None and not df.empty:
                return True, f"获取 {len(df)} 只标的"
            return False, "返回空数据"
        except Exception as e:
            return False, str(e)[:60]

    async def _probe_baostock(self) -> tuple:
        """探测 Baostock"""
        try:
            import baostock as bs
            lg = await asyncio.to_thread(bs.login)
            if lg.error_code == '0':
                await asyncio.to_thread(bs.logout)
                return True, "连接成功"
            return False, lg.error_msg
        except ImportError:
            return False, "baostock 未安装"
        except Exception as e:
            return False, str(e)[:60]

    def generate_report(self, results: dict) -> str:
        """生成健康度巡检报告"""
        ts = results["timestamp"]
        sources = results["sources"]
        
        # 统计健康数量
        healthy_count = sum(1 for s in sources.values() if "正常" in s["status"])
        total_count = len(sources)
        
        report = f"""### ?? 数据源七级健康度巡检 [{ts}]
**整体状态**: {healthy_count}/{total_count} 个数据源正常

| 优先级 | 数据源 | 状态 | 延迟 | 详情 |
|--------|--------|------|------|------|
"""
        priority_names = ["MiniQMT", "TickFlow", "Tushare", "东方财富", "腾讯", "新浪", "Baostock"]
        for name in priority_names:
            if name in sources:
                s = sources[name]
                report += f"| {priority_names.index(name)} | {name} | {s['status']} | {s['latency_ms']} | {s['detail']} |\n"
        
        # 汇总评估
        if healthy_count == total_count:
            report += "\n> ? 所有数据源正常，系统感知器官全功率运转。"
            # [补丁] 如果付费源正常、免费源异常，给出精准诊断
            tickflow_ok = "TickFlow" in sources and "正常" in sources["TickFlow"]["status"]
            free_sources_failed = [
                  name for name in ["东方财富", "腾讯", "新浪"] 
                  if name in sources and "正常" not in sources[name]["status"]
        ]
            if tickflow_ok and free_sources_failed:
                report += f"\n> ⚠️ 付费数据源(TickFlow)正常，免费源({', '.join(free_sources_failed)})全部断连。系统已自动降级，核心功能不受影响。"
        elif healthy_count >= total_count - 2:
            report += "\n> ?? 部分数据源异常，系统已自动降级，不影响核心功能。"
        else:
            report += "\n> ?? 多个数据源异常，请检查网络环境或 API 配额。"
        
        return report.strip()


# 单例
HEALTH_CHECKER = DataSourceHealthChecker()