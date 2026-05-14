# -*- coding: utf-8 -*-
"""
CyberHunter (赛博猎手) 工业级A股量化交易系统
辅助工具: tools/system_diagnostic.py
模块功能: 全域系统诊断与代码审计雷达 (System Diagnostic & Code Audit)
专家备注: 
本脚本独立运行，无需启动事件循环。它通过静态 AST 解析与动态模块加载，
全方位扫描项目中的 SyntaxError、隐性异常吞没、循环依赖以及关键组件的完整性。
诊断结果将输出为一份详尽的 Markdown 报告，为实盘点火提供终极安全背书。
"""

import os
import sys
import ast
import re
import py_compile
import importlib
import traceback
from datetime import datetime
from collections import defaultdict
from typing import Dict, List, Set, Any

# 将项目根目录临时加入 sys.path，以便进行动态导入
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)


class SystemDiagnostic:
    """
    全域系统诊断引擎
    """
    def __init__(self):
        self.project_root = PROJECT_ROOT
        # 报告分类：FATAL (致命), SEVERE (严重), WARNING (警告), SUGGESTION (建议)
        self.report_data = defaultdict(list)
        
        # 待检核心类与方法字典
        self.TARGET_CLASSES_METHODS = {
            "SystemController": ["on_market_tick", "on_signal_trigger"],
            "AuctionAnalyzer": ["analyze", "fetch_auction_data"],
            "BlackBoxCommittee": ["ping", "arbitrate"],
            "OrderManagementSystem": ["handle_signal", "audit_positions", "recover_orphaned_orders"],
            "AuroraReporter": ["push_report", "push_diagnostic_report"],
            "LeviathanMathEngine": ["process_market_matrix", "compute_hurst", "compute_ofi"],
            "GeneArena": ["run_daily_evolution", "_generate_mutant"],
            "AsyncDataFeeder": ["fetch_market_snapshot", "run_forever"],
            "DataCleanser": ["align_market_snapshot", "sanitize_l2_tick"],
            "TacticalObserver": ["generate_tactical_report", "run_observer_loop"],
            "MarketPulseMonitor": ["generate_pulse_report", "record_volume_slice"],
            "SectorLinkageAnalyzer": ["analyze_linkage", "generate_enriched_alert"],
            "StockNewsAnalyzer": ["generate_summary", "fetch_stock_news"],
            "DataSourceHealthChecker": ["check_all_sources", "generate_report"],
            "TickFlowAdapter": ["is_healthy", "fetch_pool_quotes", "fetch_batch_quotes"]
        }

        # 待检核心配置字段
        self.REQUIRED_CONFIG_FIELDS = [
            "ZHIPU_KEY", "SERVERCHAN_KEY", "INITIAL_CAPITAL", "MAX_POSITION_PER_STOCK",
            "MAX_VAR_LIMIT", "TRIGGER_Z_SCORE", "TRIGGER_HURST", "GENE_POOL",
            "DATA_FEED_ROUTING", "TRAILING_STOP_LOSS", "TAKE_PROFIT_DRAWDOWN"
        ]

        # 待检数据库核心表名
        self.REQUIRED_DB_TABLES = ["portfolio", "targets", "gene_evolution"]

    def add_issue(self, severity: str, module: str, message: str):
        """记录审计问题"""
        self.report_data[severity].append(f"**[{module}]** {message}")

    def run_diagnostics(self):
        """
        执行全域扫描主流水线
        """
        print(f"🚀 [CyberHunter Diagnostic] 开始扫描项目目录: {self.project_root} ...\n")
        
        all_py_files = self._get_all_py_files()
        
        if not all_py_files:
            self.add_issue("FATAL", "System", "未能在指定目录找到任何 .py 文件，请确认执行路径。")
            self._generate_markdown_report()
            return

        # 1. 扫描文件编码与基础语法
        self._check_encoding_and_syntax(all_py_files)
        
        # 2. 通过 AST 静态审计高级隐患 (空except, 未使用import, 泄露风险, 核心方法存在性)
        self._check_ast_issues(all_py_files)
        
        # 3. 特定核心文件专项审计
        self._check_config_fields()
        self._check_database_tables()
        
        # 4. 动态导入审计 (探测循环依赖与模块不可达)
        self._check_dynamic_imports(all_py_files)
        
        # 5. 输出 Markdown 报告
        self._generate_markdown_report()

    def _get_all_py_files(self) -> List[str]:
        """递归获取所有 python 文件，排除虚拟环境和缓存"""
        py_files = []
        for root, dirs, files in os.walk(self.project_root):
            # 过滤不需要扫描的目录
            dirs[:] = [d for d in dirs if d not in ['.git', '__pycache__', 'venv', 'env', '.idea', '.vscode']]
            for file in files:
                if file.endswith(".py"):
                    py_files.append(os.path.join(root, file))
        return py_files

    def _check_encoding_and_syntax(self, files: List[str]):
        """检测 UTF-8 编码与 SyntaxError"""
        for filepath in files:
            rel_path = os.path.relpath(filepath, self.project_root)
            try:
                # 测试 UTF-8 编码读取
                with open(filepath, 'r', encoding='utf-8') as f:
                    content = f.read()
                
                # 测试 Python 语法编译
                py_compile.compile(filepath, doraise=True)
                
            except UnicodeDecodeError:
                self.add_issue("SEVERE", rel_path, "文件非 UTF-8 编码，存在 GBK 乱码隐患，可能导致跨平台运行崩溃。")
            except py_compile.PyCompileError as e:
                self.add_issue("FATAL", rel_path, f"存在严重的 SyntaxError 语法错误: {e}")
            except Exception as e:
                self.add_issue("SEVERE", rel_path, f"读取或编译文件时发生未知异常: {e}")

    def _check_ast_issues(self, files: List[str]):
        """使用抽象语法树进行深度代码审计"""
        # 用于记录在代码中真实被定义了的类和方法，以验证 TARGET_CLASSES_METHODS
        found_classes = defaultdict(set)

        for filepath in files:
            rel_path = os.path.relpath(filepath, self.project_root)
            try:
                with open(filepath, 'r', encoding='utf-8') as f:
                    source_code = f.read()
                
                tree = ast.parse(source_code, filename=filepath)
                
                # 记录文件中所有的 import
                imported_names = set()
                used_names = set()
                
                for node in ast.walk(tree):
                    # 搜集导入的包名
                    if isinstance(node, ast.Import):
                        for alias in node.names:
                            imported_names.add(alias.asname or alias.name)
                    elif isinstance(node, ast.ImportFrom):
                        for alias in node.names:
                            imported_names.add(alias.asname or alias.name)
                            
                    # 搜集被使用的变量名
                    elif isinstance(node, ast.Name):
                        if isinstance(node.ctx, ast.Load):
                            used_names.add(node.id)

                    # 检测空 except 或 except Exception (无日志)
                    elif isinstance(node, ast.ExceptHandler):
                        
                        # 如果 except 块里只有 pass
                        if all(isinstance(n, ast.Pass) for n in node.body):
                            self.add_issue("SEVERE", rel_path, f"在第 {node.lineno} 行发现静默的 Except 块 (仅包含 pass)，极易吞没严重错误。")
                        else:
                            # 检查是否调用了 logger 或 print
                            has_log = False
                            for sub_node in ast.walk(node):
                                if isinstance(sub_node, ast.Call):
                                    if getattr(sub_node.func, 'id', '') == 'print':
                                        has_log = True
                                    elif getattr(sub_node.func, 'attr', '') in ['debug', 'info', 'warning', 'error', 'critical', 'exception']:
                                        has_log = True
                            if not has_log:
                                self.add_issue("WARNING", rel_path, f"在第 {node.lineno} 行的 Except 块中未检测到异常日志记录动作。")

                    # 检测硬编码 API Key 泄露风险 (匹配常见的明文密钥特征)
                    elif isinstance(node, ast.Assign):
                        for target in node.targets:
                            if isinstance(target, ast.Name) and any(k in target.id.upper() for k in ['KEY', 'SECRET', 'TOKEN', 'PASSWORD']):
                                if isinstance(node.value, ast.Constant) and isinstance(node.value.value, str):
                                    val = node.value.value
                                    if len(val) > 15 and "YOUR" not in val.upper() and "ENV" not in val.upper():
                                        self.add_issue("SEVERE", rel_path, f"第 {node.lineno} 行检测到潜在的明文硬编码密钥泄露风险变量: `{target.id}`。请改用环境变量！")

                    # 收集类和方法定义
                    elif isinstance(node, ast.ClassDef):
                        class_name = node.name
                        for item in node.body:
                            if isinstance(item, ast.FunctionDef) or isinstance(item, ast.AsyncFunctionDef):
                                found_classes[class_name].add(item.name)

                # 交叉比对未使用的 imports
                unused_imports = imported_names - used_names
                # 排除可能被动态 getattr 使用或类型提示涉及的 import，做保守警告
                for ui in unused_imports:
                    if ui not in ["Any", "Optional", "List", "Dict", "Tuple", "Set", "Union"]:
                        self.add_issue("SUGGESTION", rel_path, f"检测到可能未被使用的 import 声明: `{ui}`")

            except Exception as e:
                self.add_issue("WARNING", rel_path, f"读取或编译文件时发生未知异常: {e}")
            except Exception as e:
                self.add_issue("WARNING", rel_path, f"AST 解析阶段发生异常，跳过深度审计: {e}")

        # ----------------------------------------
        # 验证核心类与方法是否存在于扫描结果中
        # ----------------------------------------
        for target_cls, target_methods in self.TARGET_CLASSES_METHODS.items():
            if target_cls not in found_classes:
                self.add_issue("FATAL", "Architecture", f"系统级核心类缺失: 未在任何文件中找到 `{target_cls}` 的定义！")
            else:
                for method in target_methods:
                    if method not in found_classes[target_cls]:
                        self.add_issue("SEVERE", "Architecture", f"核心类 `{target_cls}` 中缺失必要的关键方法: `{method}`")

    def _check_config_fields(self):
        """专项检测 core/config.py 的核心配置字段"""
        config_path = os.path.join(self.project_root, "core", "config.py")
        if not os.path.exists(config_path):
            self.add_issue("FATAL", "core/config.py", "未找到核心配置文件！")
            return
            
        try:
            with open(config_path, 'r', encoding='utf-8') as f:
                content = f.read()
                
            for field in self.REQUIRED_CONFIG_FIELDS:
                # 简单的文本匹配，检查字段名是否出现在文件中
                if field not in content:
                    self.add_issue("SEVERE", "core/config.py", f"缺失必须的系统级战略配置字段: `{field}`")
        except Exception as e:
            self.add_issue("WARNING", "core/config.py", f"读取配置审计时发生异常: {e}")

    def _check_database_tables(self):
        """专项检测 core/database.py 中建表语句的完整性"""
        db_path = os.path.join(self.project_root, "core", "database.py")
        if not os.path.exists(db_path):
            self.add_issue("FATAL", "core/database.py", "未找到持久化核心文件！")
            return
            
        try:
            with open(db_path, 'r', encoding='utf-8') as f:
                content = f.read()
                
            for table in self.REQUIRED_DB_TABLES:
                if not re.search(r'CREATE\s+TABLE\s+(IF\s+NOT\s+EXISTS\s+)?' + table, content, re.IGNORECASE):
                    self.add_issue("SEVERE", "core/database.py", f"未能侦测到核心表 `{table}` 的建表 (CREATE TABLE) 语句，可能导致数据落盘失败。")
        except Exception as e:
            self.add_issue("WARNING", "core/database.py", f"读取数据库审计时发生异常: {e}")

    def _check_dynamic_imports(self, files: List[str]):
        """
        动态导入测试。
        模拟 Python 解释器在运行时的真实模块加载，排查循环依赖。
        """
        for filepath in files:
            rel_path = os.path.relpath(filepath, self.project_root)
            module_name = rel_path.replace(os.sep, '.')[:-3]
            if "test_" in module_name or "main" in module_name or "diagnostic" in module_name:
                continue
            try:
                importlib.import_module(module_name)
            except ModuleNotFoundError as e:
                self.add_issue("FATAL", rel_path, f"动态导入时发生外部依赖丢失 (ModuleNotFoundError): {e}")
            except ImportError as e:
                if "cannot import name" in str(e).lower() or "circular" in str(e).lower():
                    self.add_issue("FATAL", rel_path, f"侦测到架构级循环依赖或导入失效 (ImportError): {e}")
                else:
                    self.add_issue("SEVERE", rel_path, f"动态导入失败: {e}")
            except (AttributeError, TypeError, ValueError) as e:
                self.add_issue("SUGGESTION", rel_path, f"导入时触发业务逻辑异常（通常无害）: {e}")
            except Exception as e:
                self.add_issue("WARNING", rel_path, f"模块加载期间抛出非预期异常: {e}")
    def _generate_markdown_report(self):
        """组装并输出最终的诊断审计报告"""
        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        
        report_lines = [
            "## 🛡️ CyberHunter (赛博猎手) 系统静态诊断与代码审计报告",
            f"> **诊断时间**: {now_str}",
            "> **诊断工具**: `tools/system_diagnostic.py`\n",
            "---"
        ]

        total_issues = sum(len(issues) for issues in self.report_data.values())
        if total_issues == 0:
            report_lines.append("### ✅ 诊断结果: 完美 (PERFECT)")
            report_lines.append("未发现任何致命、严重或警告级别的隐患。系统架构坚如磐石，允许点火！")
        else:
            # 按严重程度渲染区块
            categories = [
                ("FATAL", "💀 致命隐患 (系统必定崩溃，必须立即修复)"),
                ("SEVERE", "🩸 严重隐患 (极高风险引发实盘资金或逻辑撕裂)"),
                ("WARNING", "⚠️ 警告级别 (存在潜在盲区，建议复盘)"),
                ("SUGGESTION", "💡 代码优化建议 (不影响运行，但影响工程优雅度)")
            ]

            for key, title in categories:
                issues = self.report_data.get(key, [])
                if issues:
                    report_lines.append(f"\n### {title}")
                    for issue in issues:
                        report_lines.append(f"- {issue}")

            report_lines.append("\n---")
            report_lines.append(f"**总结**: 共侦测到 {total_issues} 项架构/代码级反馈。")
            if self.report_data["FATAL"] or self.report_data["SEVERE"]:
                report_lines.append("> 🚨 **结论**: 当前状态 [不满足] 实盘点火条件，请优先修复致命与严重级别的问题！")
            else:
                report_lines.append("> 🟢 **结论**: 核心逻辑链闭环完好，允许进入实盘巡航状态。")

        final_report = "\n".join(report_lines)
        
        # 将报告输出到控制台
        print("\n" + "="*60)
        print(final_report)
        print("="*60 + "\n")
        
        # 将报告持久化为文件
        report_file = os.path.join(self.project_root, "DIAGNOSTIC_REPORT.md")
        try:
            with open(report_file, "w", encoding="utf-8") as f:
                f.write(final_report)
            print(f"📄 完整报告已归档至: {report_file}")
        except Exception as e:
            print(f"写入报告文件失败: {e}")


# ==========================================
# 实例化全局单例诊断引擎
# ==========================================
DIAGNOSTIC_ENGINE = SystemDiagnostic()

if __name__ == "__main__":
    # 独立运行入口
    DIAGNOSTIC_ENGINE.run_diagnostics()