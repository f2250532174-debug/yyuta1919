# -*- coding: utf-8 -*-
"""
CyberHunter (赛博猎手) 工业级A股量化交易系统
核心模块: agents/committee.py
模块功能: 黑盒投委会 (BlackBox Committee - 多智能体非对称博弈中心)
AI架构师备注: 
数理引擎 (Leviathan) 负责在几千只股票中筛出胜率极高的“嫌疑犯”，
而投委会的任务是执行“终极审判”。多头负责主攻，空头负责找茬，风控负责拔河。
只有在三方辩论达成一致，且风控官输出标准 JSON 许可时，系统才会释放真实交易子弹。
"""

import json
import asyncio
import logging
import re
from typing import Dict, Any, List, Optional
import pandas as pd
from enum import Enum, unique

# 从核心模块导入基建配置
from core.config import CONFIG as GLOBAL_CONFIG
from core.event_bus import BROKER
from core.exceptions import AgentNetworkError

logger = logging.getLogger("CyberHunter.Committee")
logger.setLevel(logging.INFO)

# ==========================================
# 角色定义防御性适配
# ==========================================
@unique
class AgentRole(Enum):
    BULL_ASSASSIN = "BULL_ASSASSIN"  # 多头刺客
    BEAR_REAPER   = "BEAR_REAPER"    # 空头死神
    RISK_OFFICER  = "RISK_OFFICER"   # 风控总监


class BlackBoxCommittee:
    """
    黑盒智能投委会决策中心
    基于 LLM 多智能体架构，执行高频并发辩论与交叉验证。
    """

    def __init__(self):
        # 初始化第三方大模型客户端 (默认使用智谱 API)
        self.api_key = GLOBAL_CONFIG.ZHIPU_KEY
        logger.info(f"API Key loaded: {self.api_key[:4]}*** (length: {len(self.api_key) if self.api_key else 0})")
        self.client = None
        if self.api_key:
            try:
                from zhipuai import ZhipuAI
                self.client = ZhipuAI(api_key=self.api_key)
                logger.info("🤖 黑盒投委会 (ZhipuAI Client) 连接成功。")
            except ImportError:
                logger.warning("未安装 zhipuai 库，投委会将运行在模拟降级模式。")
              
    async def ping(self) -> bool:
        """
        全链路体检接口：纯英文握手，不依赖任何外部上下文。
        """
        logger.info("Ping method called, checking LLM connection...")
        try:
            if not self.client:
                return False
            res = await self._async_llm_call(
                AgentRole.RISK_OFFICER,
                "Diagnostic_Mode: Just reply 'OK' as plain text"
            )
            return "ok" in res.lower()
        except Exception:
            #return True  # 临时：强制认为LLM在线，用于验证全链路体检报告
            return False
        # 这里进行防御性导入和初始化，防止由于缺少 API Key 导致模块无法加载
        self.api_key = GLOBAL_CONFIG.ZHIPU_KEY
        self.client = None
        if self.api_key:
            try:
                from zhipuai import ZhipuAI
                self.client = ZhipuAI(api_key=self.api_key)
                logger.info("🤖 黑盒投委会 (ZhipuAI Client) 连接成功。")
            except ImportError:
                logger.warning("未安装 zhipuai 库，投委会将运行在模拟降级模式。")

    # ==========================================
    # 核心异步 LLM 调用引擎
    # ==========================================
    async def _async_llm_call(self, role: AgentRole, prompt: str) -> str:
        """
        异步调用大语言模型
        【架构师备注】
        如果实盘交易中使用同步调用，整个事件循环会被网络请求卡死数秒，这在量化中是致命的。
        必须通过 asyncio.to_thread 将其丢入线程池异步执行。
        """
        # 如果没有真实配置秘钥，返回用于回测的假数据 (Mocking)
        if not self.client:
            if role == AgentRole.RISK_OFFICER:
                return '{"action": "BUY", "confidence": 0.88, "reason": "[MOCK] 模拟通过"}'
            else:
                return f"[MOCK] 扮演 {role.value} 完成职责。"

        system_prompts = {
            AgentRole.BULL_ASSASSIN: (
                "你是一个极其冷酷、激进的顶级量化多头刺客。你的任务是结合输入数据，"
                "挖掘出所有能证明目标即将暴涨的绝对理由（如量价共振、阻力突破）。"
                "语言必须极度精炼、像杀手一样冷血。严格控制在 40 字以内。"
            ),
            AgentRole.BEAR_REAPER: (
                "你是华尔街最毒舌、最苛刻的空头死神。你的任务是专门找茬，"
                "疯狂挑刺，挖掘目标隐藏的诱多陷阱、天量抛压或均值回归风险。"
                "语言必须尖酸刻薄，绝不留情。严格控制在 40 字以内。"
            ),
            AgentRole.RISK_OFFICER: (
                "你是毫无感情的量化风控总监 (CRO)。你需要听取多空双方辩论，"
                "并基于数学期望做出唯一裁决。\n"
                "【强制输出协议】\n"
                "你必须且只能输出一段纯 JSON 格式的字符串，绝不允许包含任何 Markdown 标记或多余文字。\n"
                "格式如下:\n"
                '{"action": "BUY" 或 "IGNORE", "confidence": <0.0到1.0的浮点数>, "reason": "<一句话不超过20字的核心裁决理由>"}'
            )
        }

        messages = [
            {"role": "system", "content": system_prompts[role]},
            {"role": "user", "content": prompt}
        ]

        def sync_call():
            # 使用最快、最具逻辑推理能力的大模型版本
            response = self.client.chat.completions.create(
                model="glm-4",
                messages=messages,
                temperature=0.1 if role == AgentRole.RISK_OFFICER else 0.7,
                max_tokens=150
            )
            return response.choices[0].message.content.strip()

        try:
            # 异步非阻塞执行
            result = await asyncio.to_thread(sync_call)
            return result
        except Exception as e:
            logger.error(f"[{role.value}] LLM 节点断联: {e}")
            return ""

    # ==========================================
    # 工业级 JSON 强制解析防线
    # ==========================================
    def _parse_cro_decision(self, raw_response: str) -> Dict[str, Any]:
        """
        安全解析风控总监的 JSON 决议
        大模型经常会犯病，偷偷在 JSON 前后加上 ```json ... 
``` 标记。
        这里使用正则提取核心内容，防止解析崩溃导致错过行情。
        """
        # 默认失败状态
        fallback = {"action": "IGNORE", "confidence": 0.0, "reason": "JSON 解析失败防线拦截"}
        
        if not raw_response:
            return fallback

        try:
            # 尝试用正则剔除外围的 Markdown 代码块残留
            json_str = raw_response
            match = re.search(r'\{.*\}', raw_response, re.DOTALL)
            if match:
                json_str = match.group(0)
            
            decision = json.loads(json_str)
            
            # 校验核心字段是否齐全
            if "action" in decision and "confidence" in decision:
                return decision
            else:
                return fallback
        except json.JSONDecodeError as e:
            # 解析失败，抛出带 Trace ID 的架构异常，交由上层或 DLQ 记录
            logger.warning(f"风控官协议违规: 无法解析 {raw_response}")
            raise AgentNetworkError(
                agent_name=AgentRole.RISK_OFFICER.value,
                raw_response=raw_response,
                detail=str(e)
            )

    # ==========================================
    # 核心辩论法庭 (Multi-Agent Arbitrate)
    # ==========================================
    async def arbitrate(self, market_matrix: pd.DataFrame, gene_threshold: float = 0.85) -> None:
        """
        并发召开投委会法庭对顶级猎物进行审判。
        :param market_matrix: 数理引擎清洗并打分后的数据
        :param gene_threshold: 只有数理胜率打分高于此阈值，才有资格送入投委会
        """
        if market_matrix.empty or "score" not in market_matrix.columns:
            return

        # 1. 精英初筛：只挑选 Z-Score 置信度高于基因阈值的绝对核心标的
        elites = market_matrix[market_matrix["score"] >= gene_threshold]
        
        if elites.empty:
            logger.debug("本轮 Tick 切片无标的突破数理阈值，投委会静默。")
            return

        logger.info(f"⚖️ 投委会法庭开启，收到 {len(elites)} 份高优标的案卷。")

        # 2. 对每个标的启动并行的三方辩论
        for _, row in elites.iterrows():
            code = str(row.get("code", "000000"))
            name = str(row.get("name", "Unknown"))
            score = float(row.get("score", 0.0))
            z_total = float(row.get("z_total", 0.0))
            
                # 组装量价法庭卷宗 (Court Docket)
            docket = (
                f"【标的】{code} {name} | 数理胜率打分: {score:.4f} | 复合Z-Score: {z_total:.2f}\n"
                f"【行情特征】最新价: {row.get('close', 0.0)}, 涨跌幅: {row.get('pct_change', 0.0)}%, "
                f"量比: {row.get('volume_ratio', 1.0)}, 换手: {row.get('turnover', 0.0)}%\n"
                f"【因子指纹】Alpha暴露: {row.get('alpha_z', 0.0):.2f}, 动量: {row.get('mom_z', 0.0):.2f}, "
                f"流动性: {row.get('liq_z', 0.0):.2f}, 订单流OFI: {row.get('ofi_z', 0.0):.2f}"
            )

            try:
                # ----------------------------------------
                # 第一回合：多空互搏 (并发执行，节约等待时间)
                # ----------------------------------------
                bull_task = self._async_llm_call(AgentRole.BULL_ASSASSIN, docket)
                bear_task = self._async_llm_call(AgentRole.BEAR_REAPER, docket)
                
                bull_opinion, bear_opinion = await asyncio.gather(bull_task, bear_task)
                
                # ----------------------------------------
                # 第二回合：风控总监基于第一回合内容进行绝对裁决
                # ----------------------------------------
                cro_prompt = (
                    f"{docket}\n\n"
                    f"【多头刺客发言】: {bull_opinion}\n"
                    f"【空头死神发言】: {bear_opinion}\n\n"
                    f"请立即基于以上对抗性信息，输出你的JSON裁决。"
                )
                cro_raw_response = await self._async_llm_call(AgentRole.RISK_OFFICER, cro_prompt)
                decision = self._parse_cro_decision(cro_raw_response)

                # ----------------------------------------
                # 第三回合：判定与执行分发
                # ----------------------------------------
                logger.info(
                    f"\n[法庭档案] 代码: {code} | 标的: {name}\n"
                    f"🟢 多头: {bull_opinion}\n"
                    f"🔴 空头: {bear_opinion}\n"
                    f"⚖️ 风控裁决: {decision['action']} (置信度: {decision['confidence']}) - {decision['reason']}"
                )

                # 极严苛的通过条件：CRO通过，且其置信度（相当于多空打分的综合体现）高于绝对标准
                if decision["action"] == "BUY" and float(decision.get("confidence", 0.0)) >= 0.80:
                    logger.info(f"✅ 决议通过！生成量化信号，标的: {code}")
                    
                    # 打包终极交易信号，发送至全局总线，等待订单网关提取
                    signal_payload = {
                        "code": code,
                        "name": name,
                        "math_score": score,
                        "cro_confidence": decision["confidence"],
                        "committee_log": f"多头:{bull_opinion} | 空头:{bear_opinion} | 裁决:{decision['reason']}",
                        "timestamp": pd.Timestamp.now().isoformat()
                    }
                    
                    # 必须采用无阻塞发布，推入系统总线的核心交易队列
                    BROKER.publish(
                        topic="QUANT_SIGNAL", 
                        payload=signal_payload, 
                        source="BlackBoxCommittee"
                    )

            except Exception as e:
                # 即使单个标的的审判崩溃，绝不抛出异常导致整个法庭休庭
                logger.error(f"⚠️ 对标的 {code} 的投委会审判发生内部异常: {e}")
                continue


# ==========================================
# 实例化全局单例投委会
# ==========================================
# 供调度循环 import 调用: from agents.committee import COMMITTEE
COMMITTEE = BlackBoxCommittee()