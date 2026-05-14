# -*- coding: utf-8 -*-
"""
CyberHunter (赛博猎手) 工业级A股量化交易系统
核心基建: core/event_bus.py
模块功能: 全局异步事件代理总线 (Global Asynchronous Event Broker)
架构师备注:
在高频量化系统中，组件间的解耦至关重要。本模块基于发布/订阅 (Pub/Sub) 模式设计。
我们采用无阻塞的 `put_nowait` 结合严格的背压 (Backpressure) 熔断机制，确保当消费者（如策略引擎、网关记录器）
处理速度跟不上生产者（如Tick行情流）时，系统能够主动抛出异常而不是引发内存灾难（OOM）。
死信队列 (DLQ) 的引入，保证了任何因脏数据或网络闪断导致的策略崩溃，都能保留尸体以供盘后分析 (Post-mortem)。
"""

import asyncio
import time
import uuid
import logging
import traceback
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Coroutine, Tuple, Optional

# 强制要求从异常矩阵中导入核心拦截异常
# 注意：这要求你在 core/exceptions.py 中已定义这两个异常类
from core.exceptions import BackpressureBufferOverflow, DeadLetterQueueFullError

# 初始化工业级日志器
logger = logging.getLogger("CyberHunter.EventBus")
logger.setLevel(logging.DEBUG)


# ==========================================
# 1. 标准化事件协议 (Event Protocol)
# ==========================================
@dataclass(frozen=True)
class Event:
    """
    系统标准事件协议类
    架构师解释: 
    使用 @dataclass(frozen=True) 极其关键。在并发环境下，事件一旦被发布，就相当于
    泼出去的水。如果允许消费者修改事件负载（Payload），将导致幽灵竞态条件（Race Condition），
    使得排查数据污染变得不可能。因此，事件在全生命周期内必须是绝对不可变的 (Immutable)。
    """
    topic: str
    payload: Any
    
    # 自动生成全局唯一ID，避免重复消费并支持分布式链路追踪 (Traceability)
    event_id: str = field(
        default_factory=lambda: f"EVT-{uuid.uuid4().hex[:16].upper()}", 
        init=False
    )
    
    # 记录事件诞生的绝对时间戳，用于审计中间件计算总线流转延迟 (Latency)
    timestamp: float = field(
        default_factory=time.time, 
        init=False
    )
    
    # 事件源标识，防止环形路由死循环，也便于隔离不同数据源的行情
    source: str = "SYSTEM"
    # 事件优先级。0为最高（风控告警），1为高（交易指令），10为普通（行情Tick）
    priority: int = 10


# ==========================================
# 2. 审计中间件架构 (Audit Middleware)
# ==========================================
class EventMiddleware(ABC):
    """
    事件中间件抽象基类
    采用责任链模式 (Chain of Responsibility)。允许在事件被消费者接收前，
    进行统一的鉴权、清洗、延迟计算或降级丢弃。
    """
    @abstractmethod
    async def process(self, event: Event) -> Optional[Event]:
        """
        处理拦截函数
        :return: 若返回 None，则该事件将被静默丢弃（用于限流保护）。
        """
        pass


class AuditMiddleware(EventMiddleware):
    """
    延迟审计中间件
    架构师解释:
    在金融系统中，时间就是金钱。此中间件负责监控事件在队列中的积压时间。
    如果发现 "QUANT_SIGNAL" (量化信号) 或 "ORDER_EXECUTE" (订单执行) 等核心事件
    从产生到被分发所经历的时间超过 50ms，将立即触发告警。这通常意味着工作协程数不足或发生了阻塞。
    """
    def __init__(self, latency_threshold_ms: float = 50.0):
        self.latency_threshold_sec = latency_threshold_ms / 1000.0

    async def process(self, event: Event) -> Optional[Event]:
        # 仅对时间敏感的核心交易与信号事件进行严格审计
        if event.topic in ("QUANT_SIGNAL", "ORDER_EXECUTE", "RISK_ALERT"):
            current_time = time.time()
            latency = current_time - event.timestamp
            
            if latency > self.latency_threshold_sec:
                logger.warning(
                    f"⚠️ [审计告警] 性能降级检测: 事件 {event.event_id} (主题: {event.topic}) "
                    f"总线流转延迟高达 {latency * 1000:.2f} ms! 阈值: {self.latency_threshold_sec * 1000} ms. "
                    f"建议检查消费者并发度或系统 CPU 负载。"
                )
        return event


# ==========================================
# 3. 全局唯一的异步事件代理 (AsyncEventBroker)
# ==========================================
class AsyncEventBroker:
    """
    赛博猎手 异步事件代理引擎
    负责全域事件的双工分发、背压控制、死信管理和优雅启停。
    """
    def __init__(self, maxsize: int = 20000, dlq_maxsize: int = 5000, worker_count: int = 4):
        """
        :param maxsize: 主队列最大容量。过大导致OOM，过小导致频繁背压。20000是一个适合中高频的经验值。
        :param dlq_maxsize: 死信队列最大容量。
        :param worker_count: 消费者分发协程的数量。
        """
       # 【核心升级】 引入优先级队列。优先级数值越低，越先被处理。
        self.queue: asyncio.PriorityQueue = asyncio.PriorityQueue(maxsize=maxsize)
        self.dlq: asyncio.Queue = asyncio.Queue(maxsize=dlq_maxsize)
        
        # 订阅关系表: 字典映射 (Topic -> 异步回调函数列表)
        self.subscribers: Dict[str, List[Callable[[Event], Coroutine[Any, Any, None]]]] = {}
        
        # 中间件链表
        self.middlewares: List[EventMiddleware] = []
        
        # 运行时状态管理
        self._workers: List[asyncio.Task] = []
        self._dlq_worker: Optional[asyncio.Task] = None
        self._is_running: bool = False
        self._worker_count: int = worker_count
        
        # 统计指标 (Telemetry)
        self._stats = {
            "published": 0,
            "consumed": 0,
            "dropped_by_backpressure": 0,
            "dead_letters": 0
        }

    def add_middleware(self, middleware: EventMiddleware) -> None:
        """注册总线中间件"""
        self.middlewares.append(middleware)

    def subscribe(self, topic: str, callback: Callable[[Event], Coroutine[Any, Any, None]]) -> None:
        """
        订阅指定主题
        架构师解释:
        强制要求 callback 为 async def 定义的协程函数。因为事件总线在 asyncio 事件循环中运行，
        如果混入同步阻塞代码 (如 time.sleep 或 requests.get)，将直接卡死整个总线 (Event Loop Block)。
        """
        if topic not in self.subscribers:
            self.subscribers[topic] = []
        self.subscribers[topic].append(callback)
        logger.info(f"成功订阅主题 [{topic}], 消费者地址: {callback.__name__}")

    def publish(self, topic: str, payload: Any, source: str = "SYSTEM") -> None:
        """
        【核心1】 非阻塞发布与背压控制 (Backpressure)
        架构师解释: 
        这里坚决不使用 `await self.queue.put()`。对于高频行情网关来说，发布操作必须是 0 阻塞的 (Fire-and-forget)。
        如果消费者卡顿导致主队列积压至 `maxsize`，`put_nowait` 会触发 `QueueFull`。
        此时我们将其转化为业务侧的 `BackpressureBufferOverflow`，由上层决定是熔断限流还是丢弃 Tick，
        绝不能让行情接收端被静默挂起。
        """
        # [新增] 优先级映射逻辑：0最高，10最低
        priority_map = {
            "RISK_ALERT": 0,
            "RISK_ACTION": 1,
            "QUANT_SIGNAL": 1,
            "ORDER_EXECUTE": 1,
            "MARKET_TICK": 10,
            "SYSTEM": 10
        }
        event_priority = priority_map.get(topic, 10)
        event = Event(topic=topic, payload=payload, source=source, priority=event_priority)
    
        event = Event(topic=topic, payload=payload, source=source)
        current_qsize = self.queue.qsize()
        danger_threshold = int(self.queue.maxsize * 0.9) # 达到 90% 容量即判为高危
        
        if current_qsize > danger_threshold:
            # 如果队列已经高危，且当前事件是低优先级的行情数据，直接丢弃以自保
            if event.priority > 5: # 优先级低于5的视为非核心数据
                self._stats["dropped_by_backpressure"] += 1
                logger.error(f"🚨 [前置背压] 队列高危({current_qsize}/{self.queue.maxsize})，主动丢弃低优事件: {topic}")
                return None # 直接返回，不放入队列
        try:
            # 放入时带上优先级，PriorityQueue 将根据元组第一个元素 (priority) 排序
            self.queue.put_nowait((event.priority, event))
            self._stats["published"] += 1
        except asyncio.QueueFull:
            self._stats["dropped_by_backpressure"] += 1
            logger.critical(
                f"🚨 [背压熔断] 事件总线主队列已满 (容量: {self.queue.maxsize})! "
                f"事件 {event.topic} 被迫丢弃。消费者可能已完全卡死！"
            )
            # 抛出工业级异常，交由 core.exceptions 中的机制进行全局拦截报警
            raise BackpressureBufferOverflow(
                message="系统主事件总线遭遇极度背压，发生内存溢出保护拦截",
                context={"topic": topic, "queue_depth": self.queue.qsize()}
            )

    # ==========================================
    # 4. 双工分发与核心循环 (Worker Loops)
    # ==========================================
    async def _worker_loop(self, worker_id: int) -> None:
        """消费者分发协程"""
        logger.info(f"[Bus Worker {worker_id}] 启动完毕，开始监听总线...")
        while self._is_running:
            try:
                # 获取事件
                # 解包取出真实的 Event 对象
                _priority, event = await self.queue.get()  
                
                # 1. 经过审计中间件链
                drop_flag = False
                for mw in self.middlewares:
                    event_out = await mw.process(event)
                    if event_out is None:
                        drop_flag = True
                        break
                    event = event_out
                
                if drop_flag:
                    self.queue.task_done()
                    continue

                # 2. 分发给所有订阅者
                callbacks = self.subscribers.get(event.topic, [])
                if not callbacks:
                    # 无人订阅的事件，直接跳过
                    pass
                else:
                    # 使用 asyncio.gather 并发执行同一 topic 下的多个订阅者
                    # 并设置 return_exceptions=True 防止单个订阅者崩溃导致 gather 抛出异常
                    results = await asyncio.gather(
                        *[cb(event) for cb in callbacks],
                        return_exceptions=True
                    )
                    
                    # 3. 【核心2】 死信队列 (DLQ) 异常接管
                    # 遍历结果，寻找返回 Exception 对象的订阅者
                    for callback_func, result in zip(callbacks, results):
                        if isinstance(result, Exception):
                            # 获取栈追踪信息
                            tb_str = "".join(traceback.format_exception(type(result), result, result.__traceback__))
                            self._handle_dead_letter(event, result, tb_str, callback_func.__name__)

                self._stats["consumed"] += 1
                self.queue.task_done()

            except asyncio.CancelledError:
                # 协程被优雅取消的正常信号，直接退出循环
                break
            except Exception as e:
                logger.error(f"[Bus Worker {worker_id}] 发生未捕获致命错误: {e}", exc_info=True)

    def _handle_dead_letter(self, event: Event, exception: Exception, tb_str: str, consumer_name: str) -> None:
        """
        处理失败事件，推入死信队列。
        架构师解释：
        千万不要在事件主循环中直接打印长篇大论的报错日志，这会严重阻塞事件循环。
        我们将完整的异常上下文打包推入 DLQ，由专门的 DLQ Worker 进行异步持久化或钉钉/Server酱告警。
        """
        self._stats["dead_letters"] += 1
        dlq_payload: Tuple[Event, Exception, str, str] = (event, exception, tb_str, consumer_name)
        
        try:
            self.dlq.put_nowait(dlq_payload)
            logger.critical(f"💀 [死信产生] 事件 {event.event_id}({event.topic}) 在 {consumer_name} 中处理崩溃！已推入 DLQ。")
        except asyncio.QueueFull:
            # 当死信队列也满时，说明系统处于极度恶劣的雪崩状态。必须强行抛出阻断异常。
            logger.critical("💥 [核爆级异常] 死信队列已满！无法记录策略崩溃上下文，数据丢失确认！")
            raise DeadLetterQueueFullError(
                message="死信队列发生溢出，无法承载更多的策略崩溃事件",
                context={"event_id": event.event_id, "consumer": consumer_name}
            )

    async def _dlq_worker_loop(self) -> None:
        """死信队列专门处理协程"""
        logger.info("[DLQ Worker] 启动完毕，死信雷达已上线...")
        while self._is_running:
            try:
                # 获取死信记录
                event, exception, tb_str, consumer_name = await self.dlq.get()
                
                # 架构师备注: 
                # 在真实生产环境中，这里应该将信息写入数据库的 dead_letters 表，
                # 或者通过 core.config 中配置的 ServerChan / 钉钉机器人发送最高级别告警。
                # 此处通过 CRITICAL 级别日志固化记录。
                logger.critical(#[新增] 此处为架构预留点。在正式生产环境中，应将此条死信记录写入数据库的 dead_letters 表。
                # 实现建议: await DATABASE.save_dead_letter(event, exception, tb_str)
                # 这样即使系统重启，崩溃现场也不会丢失。
                    f"\n{'='*50}\n"
                    f"💀 猎手系统死信详细报告 (Dead Letter Report)\n"
                    f"事件 ID: {event.event_id}\n"
                    f"事件 Topic: {event.topic}\n"
                    f"发生源: {event.source}\n"
                    f"崩溃节点 (消费者): {consumer_name}\n"
                    f"异常类型: {type(exception).__name__}\n"
                    f"异常详情: {exception}\n"
                    f"事件载荷 (Payload): {event.payload}\n"
                    f"堆栈追溯 (Traceback):\n{tb_str}\n"
                    f"{'='*50}"
                )
                self.dlq.task_done()
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"[DLQ Worker] 死信处理器自身发生崩溃: {e}")

    # ==========================================
    # 5. 生命周期管理 (Lifecycle)
    # ==========================================
    async def start(self) -> None:
        """
        【核心4】 启动事件总线网络
        架构师解释: 
        通过启动多个 Worker，实现对不同主题事件的并发分发。
        """
        if self._is_running:
            logger.warning("EventBroker 已经在运行中，请勿重复启动。")
            return
            
        self._is_running = True
        
        # 默认挂载核心审计中间件
        self.add_middleware(AuditMiddleware())
        
        # 启动主事件分发协程
        for i in range(self._worker_count):
            task = asyncio.create_task(self._worker_loop(worker_id=i))
            self._workers.append(task)
            
        # 启动死信队列处理协程
        self._dlq_worker = asyncio.create_task(self._dlq_worker_loop())
        logger.info(f"🚀 CyberHunter Event Broker 启动成功，包含 {self._worker_count} 个执行引擎。")

    async def stop(self) -> None:
        """
        【核心4】 优雅停机 (Graceful Shutdown)
        架构师解释:
        在停止服务时，绝对不能直接 sys.exit()。如果内存队列中还有未处理完毕的撤单事件，
        强制关机将导致实盘持仓与系统逻辑严重背离（即“单边敞口”）。
        这里使用 await queue.join() 阻塞主线程，直到系统确保每一条事件都被安全处理完毕。
        """
        logger.info("⚠️ 接收到停机指令，正在执行优雅停机序列 (Graceful Shutdown)...")
        self._is_running = False
        
        # 1. 挂起等待，直到主队列中所有存量事件被分发并执行完毕
        if not self.queue.empty():
            logger.info(f"等待主队列排空，剩余事件数量: {self.queue.qsize()}")
        await self.queue.join()
        
        # 2. 取消主工作协程
        for task in self._workers:
            task.cancel()
            
        # 3. 等待死信队列排空并持久化完毕
        if not self.dlq.empty():
            logger.info(f"等待死信队列排空，剩余死信数量: {self.dlq.qsize()}")
        await self.dlq.join()
        
        # 4. 取消死信工作协程
        if self._dlq_worker:
            self._dlq_worker.cancel()
            
        # 等待 asyncio 底层清理被 cancel 的 task
        await asyncio.gather(*self._workers, self._dlq_worker, return_exceptions=True)
        
        logger.info(f"🛑 总线已安全关闭。运行时统计: {self._stats}")


# ==========================================
# 6. 全局单例实例化 (Singleton Injection)
# ==========================================
# 在工程的任意模块中，直接 from core.event_bus import BROKER 即可使用。
# 这保证了全域只有一个事件分发中枢。
BROKER = AsyncEventBroker()