"""
统一并发执行器演示 - Unified Concurrent Executor Demo

本演示程序展示三种并发模型在不同场景下的性能表现：

1. CPU 密集型任务 → 进程池
2. IO 密集型任务 → 线程池
3. 高并发 IO 任务 → 异步协程池

同时演示：
- 任务依赖编排（顺序执行链、并行后汇聚）
- 回调机制与自动重试
- 统一日志、统一结果收集、统一异常上报

运行方式:
    python demo.py

作者: Production Grade
版本: 1.0.0
"""

import logging
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime
from typing import (
    Any,
    Callable,
    Dict,
    List,
    Optional,
)

from executors import (
    ConcurrentExecutor,
    ExecutorConfig,
    ExecutorStats,
    TaskResult,
)
from tasks import (
    AsyncIOTasks,
    CPUTasks,
    IOTasks,
)

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] [%(levelname)s] [%(name)s] [%(process)d] - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    stream=sys.stdout,
)

logger = logging.getLogger("MainDemo")


@dataclass
class DemoResult:
    """
    单个演示场景的结果数据类
    """

    name: str
    executor_type: str
    task_count: int
    success_count: int
    failure_count: int
    duration: float
    max_workers: int
    queue_size: int

    @property
    def success_rate(self) -> float:
        """成功率百分比"""
        if self.task_count == 0:
            return 0.0
        return (self.success_count / self.task_count) * 100.0

    @property
    def throughput(self) -> float:
        """吞吐量：每秒完成的任务数"""
        if self.duration == 0:
            return 0.0
        return self.success_count / self.duration

    def to_dict(self) -> Dict[str, Any]:
        """转换为字典"""
        return {
            "name": self.name,
            "executor_type": self.executor_type,
            "task_count": self.task_count,
            "success_count": self.success_count,
            "failure_count": self.failure_count,
            "duration": round(self.duration, 4),
            "success_rate": round(self.success_rate, 2),
            "throughput": round(self.throughput, 2),
            "max_workers": self.max_workers,
        }


class ResultCollector:
    """
    结果收集器 - 统一收集和管理所有演示场景的结果

    功能：
    1. 记录每个场景的开始和结束时间
    2. 收集任务结果
    3. 计算统计信息
    4. 生成对比报告
    """

    def __init__(self) -> None:
        self._results: List[DemoResult] = []
        self._start_times: Dict[str, float] = {}
        self._raw_results: Dict[str, Dict[str, TaskResult[Any]]] = {}

    def record_start(self, name: str) -> None:
        """
        记录场景开始时间

        Args:
            name: 场景名称
        """
        self._start_times[name] = time.time()
        logger.info("")
        logger.info("=" * 80)
        logger.info("  开始: %s", name)
        logger.info("=" * 80)
        logger.info("")

    def record_end(
        self,
        name: str,
        results: Dict[str, TaskResult[Any]],
        executor_type: str,
        max_workers: int,
        queue_size: int = 0,
    ) -> DemoResult:
        """
        记录场景结束时间和结果

        Args:
            name: 场景名称
            results: 任务结果字典
            executor_type: 执行器类型
            max_workers: 最大并发数
            queue_size: 队列大小

        Returns:
            DemoResult 结果对象
        """
        end_time = time.time()
        start_time = self._start_times.get(name, end_time)
        duration = end_time - start_time

        success_count = sum(1 for r in results.values() if r.success)
        failure_count = len(results) - success_count

        demo_result = DemoResult(
            name=name,
            executor_type=executor_type,
            task_count=len(results),
            success_count=success_count,
            failure_count=failure_count,
            duration=duration,
            max_workers=max_workers,
            queue_size=queue_size,
        )

        self._results.append(demo_result)
        self._raw_results[name] = results

        logger.info("")
        logger.info("=" * 80)
        logger.info("  完成: %s", name)
        logger.info("=" * 80)
        logger.info("  执行器类型: %s", executor_type)
        logger.info("  最大并发数: %d", max_workers)
        logger.info("  队列大小: %d", queue_size)
        logger.info("  总任务数: %d", len(results))
        logger.info("  成功数: %d", success_count)
        logger.info("  失败数: %d", failure_count)
        logger.info("  成功率: %.1f%%", demo_result.success_rate)
        logger.info("  耗时: %.3f 秒", duration)
        logger.info("  吞吐量: %.2f 任务/秒", demo_result.throughput)
        logger.info("")

        return demo_result

    def get_all_results(self) -> List[DemoResult]:
        """获取所有演示结果"""
        return list(self._results)

    def get_summary(self) -> Dict[str, Any]:
        """获取汇总信息"""
        total_tasks = sum(r.task_count for r in self._results)
        total_success = sum(r.success_count for r in self._results)
        total_failure = sum(r.failure_count for r in self._results)
        total_duration = sum(r.duration for r in self._results)

        return {
            "total_scenarios": len(self._results),
            "total_tasks": total_tasks,
            "total_success": total_success,
            "total_failure": total_failure,
            "overall_success_rate": (
                (total_success / total_tasks * 100) if total_tasks > 0 else 0.0
            ),
            "total_duration": round(total_duration, 4),
            "results": [r.to_dict() for r in self._results],
        }

    def print_comparison_report(self) -> None:
        """打印详细的对比报告"""
        if not self._results:
            logger.warning("没有演示结果可展示")
            return

        print("\n" + "=" * 80)
        print("  并 发 模 型 性 能 对 比 报 告")
        print("=" * 80)

        print("\n┌" + "─" * 76 + "┐")
        print("│" + " " * 25 + "性 能 对 比 表" + " " * 28 + "│")
        print("├" + "─" * 76 + "┤")
        print(
            "│ {:<24} │ {:<10} │ {:<6} │ {:<6} │ {:<8} │ {:<10} │".format(
                "场景", "执行器", "任务数", "成功", "耗时(s)", "吞吐量"
            )
        )
        print("├" + "─" * 76 + "┤")

        for r in self._results:
            print(
                "│ {:<24} │ {:<10} │ {:<6} │ {:<6} │ {:<8.3f} │ {:<10.2f} │".format(
                    r.name[:22],
                    r.executor_type,
                    r.task_count,
                    r.success_count,
                    r.duration,
                    r.throughput,
                )
            )

        print("└" + "─" * 76 + "┘")

        print("\n" + "=" * 80)
        print("  关 键 观 察")
        print("=" * 80)

        sorted_by_speed = sorted(self._results, key=lambda x: x.throughput, reverse=True)
        fastest = sorted_by_speed[0]
        slowest = sorted_by_speed[-1]

        print(f"\n  1. 吞吐量最高: {fastest.name} ({fastest.throughput:.2f} 任务/秒)")
        print(f"     - 执行器: {fastest.executor_type}")
        print(f"     - 最大并发: {fastest.max_workers}")

        print(f"\n  2. 吞吐量最低: {slowest.name} ({slowest.throughput:.2f} 任务/秒)")
        print(f"     - 执行器: {slowest.executor_type}")

        if len(self._results) >= 2:
            speedup = fastest.throughput / slowest.throughput if slowest.throughput > 0 else 1
            print(f"\n  3. 最快 vs 最慢: {speedup:.1f} 倍性能差异")

        print("\n" + "=" * 80)
        print("  适 用 场 景 建 议")
        print("=" * 80)

        print("""
  ┌─────────────────────────────────────────────────────────────────────────┐
  │  执行器类型    │  适用场景                              │  原因        │
  ├─────────────────────────────────────────────────────────────────────────┤
  │  进程池        │  CPU 密集型任务                        │  绕过 GIL    │
  │                │  (数学计算、数据处理、ML推理)          │  真正并行    │
  ├─────────────────────────────────────────────────────────────────────────┤
  │  线程池        │  中等并发 IO 任务                     │  开销适中    │
  │                │  (文件读写、数据库查询、< 50 并发)   │  易于调试    │
  ├─────────────────────────────────────────────────────────────────────────┤
  │  异步协程池    │  高并发 IO 任务                       │  开销极小    │
  │                │  (API 调用、爬虫、> 50 并发)         │  单线程事件  │
  └─────────────────────────────────────────────────────────────────────────┘
""")


collector = ResultCollector()


def print_separator(title: str = "") -> None:
    """打印分隔线"""
    print("\n" + "=" * 80)
    if title:
        print(f"  {title}")
        print("=" * 80)
    print()


def demo_cpu_intensive_process_pool() -> DemoResult:
    """
    DEMO 1: CPU 密集型任务 - 进程池

    场景说明：
    - 任务类型：斐波那契计算、素数判断、数学计算
    - 执行器：进程池
    - 原因：CPU 密集型任务需要真正的并行，进程池可以绕过 GIL

    预期结果：
    - 多进程同时运行，充分利用多核 CPU
    - 进程间通信有一定开销，但计算密集时可以忽略
    """
    scene_name = "CPU 密集型任务 (进程池)"

    executor = ConcurrentExecutor(
        process_config=ExecutorConfig(
            max_workers=4,
            queue_size=100,
            name="cpu_process_pool",
        )
    )

    collector.record_start(scene_name)

    task_count = 6
    task_ids: List[str] = []

    for i in range(task_count):
        if i % 3 == 0:
            n = 35 + (i % 3) * 2
            tid = executor.submit_process(
                CPUTasks.fibonacci_task,
                n,
                task_id=f"cpu-fib-{i}",
            )
            logger.info("  提交任务 [%d/%d]: 斐波那契(%d) -> %s", i + 1, task_count, n, tid)
        elif i % 3 == 1:
            num = 1000003 + i * 10000
            tid = executor.submit_process(
                CPUTasks.prime_check_task,
                num,
                task_id=f"cpu-prime-{i}",
            )
            logger.info("  提交任务 [%d/%d]: 素数判断(%d) -> %s", i + 1, task_count, num, tid)
        else:
            iterations = 500000 + i * 100000
            tid = executor.submit_process(
                CPUTasks.heavy_math_task,
                iterations,
                task_id=f"cpu-math-{i}",
            )
            logger.info("  提交任务 [%d/%d]: 数学计算(%d次) -> %s", i + 1, task_count, iterations, tid)

        task_ids.append(tid)

    logger.info("")
    logger.info("  等待 %d 个 CPU 密集型任务完成...", task_count)
    logger.info("  (进程正在并行执行，绕过 GIL 限制)")

    results = executor.process_pool.wait_all(timeout=60.0)

    logger.info("")
    logger.info("  任务执行详情:")
    for task_id, result in results.items():
        if result.success:
            logger.info("    ✓ %s: 结果=%s, 耗时=%.3fs", task_id, result.result, result.execution_time)
        else:
            logger.error("    ✗ %s: 失败 - %s", task_id, result.error_message)

    executor.shutdown_all(wait=True)

    return collector.record_end(
        name=scene_name,
        results=results,
        executor_type="进程池",
        max_workers=4,
        queue_size=100,
    )


def demo_io_intensive_thread_pool() -> DemoResult:
    """
    DEMO 2: IO 密集型任务 - 线程池

    场景说明：
    - 任务类型：模拟文件读写、网络请求、数据库查询
    - 执行器：线程池
    - 原因：IO 等待时线程让出 CPU，适合中等并发

    预期结果：
    - 线程在 IO 等待时会阻塞，但 GIL 会被释放
    - 适合并发数不太高的场景 (< 50)
    """
    scene_name = "IO 密集型任务 (线程池)"

    executor = ConcurrentExecutor(
        thread_config=ExecutorConfig(
            max_workers=10,
            queue_size=1000,
            name="io_thread_pool",
        )
    )

    collector.record_start(scene_name)

    task_count = 20
    task_ids: List[str] = []

    for i in range(task_count):
        if i % 4 == 0:
            delay = 100 + (i % 5) * 20
            tid = executor.submit_thread(
                IOTasks.read_file_task,
                f"/data/file_{i}.txt",
                delay,
                task_id=f"io-read-{i}",
            )
        elif i % 4 == 1:
            delay = 150 + (i % 5) * 30
            tid = executor.submit_thread(
                IOTasks.write_file_task,
                f"/output/file_{i}.txt",
                f"内容 {i}" * 10,
                delay,
                task_id=f"io-write-{i}",
            )
        elif i % 4 == 2:
            delay = 200 + (i % 5) * 40
            tid = executor.submit_thread(
                IOTasks.http_request_task,
                f"https://api.example.com/resource/{i}",
                delay,
                task_id=f"io-http-{i}",
            )
        else:
            delay = 250 + (i % 5) * 50
            tid = executor.submit_thread(
                IOTasks.db_query_task,
                f"SELECT * FROM table_{i}",
                delay,
                task_id=f"io-db-{i}",
            )

        task_ids.append(tid)

    logger.info("  已提交 %d 个 IO 密集型任务，使用 %d 个线程", task_count, 10)
    logger.info("  (线程在 IO 等待时会让出 CPU)")

    results = executor.thread_pool.wait_all(timeout=30.0)

    success_count = sum(1 for r in results.values() if r.success)
    total_time = sum(r.execution_time for r in results.values())
    avg_time = total_time / len(results) if results else 0

    logger.info("  平均任务执行时间: %.3fs", avg_time)
    logger.info("  累计执行时间: %.3fs (如串行执行需要这么久)", total_time)
    logger.info("  实际耗时: 见上方统计 (并行执行节省了时间)")

    executor.shutdown_all(wait=True)

    return collector.record_end(
        name=scene_name,
        results=results,
        executor_type="线程池",
        max_workers=10,
        queue_size=1000,
    )


def demo_high_concurrency_async_pool() -> DemoResult:
    """
    DEMO 3: 高并发 IO 任务 - 异步协程池

    场景说明：
    - 任务类型：模拟批量 API 调用
    - 执行器：异步协程池
    - 原因：高并发场景下，异步协程的上下文切换开销最小

    预期结果：
    - 单线程 + 事件循环，支持极高并发
    - 任务在 IO 等待时自动让出控制权
    - 这应该是三种模式中性能最好的
    """
    scene_name = "高并发 IO 任务 (异步协程池)"

    executor = ConcurrentExecutor(
        async_config=ExecutorConfig(
            max_workers=50,
            queue_size=10000,
            name="async_pool",
        )
    )

    collector.record_start(scene_name)

    task_count = 50
    task_ids: List[str] = []

    endpoints = [
        "/api/users",
        "/api/orders",
        "/api/products",
    ]

    logger.info("  提交 %d 个高并发 API 调用任务...", task_count)
    logger.info("  (使用 asyncio 事件循环，单线程支持高并发)")

    for i in range(task_count):
        endpoint = endpoints[i % 3]
        params: Dict[str, Any] = {"id": i, "page": i % 10}
        delay = 50 + (i % 20) * 10

        tid = executor.submit_async(
            AsyncIOTasks.api_call,
            endpoint,
            params,
            delay,
            task_id=f"async-api-{i}",
        )
        task_ids.append(tid)

    logger.info("  所有 %d 个任务已提交，等待完成...", task_count)

    results = executor.async_pool.wait_all(timeout=30.0)

    success_count = sum(1 for r in results.values() if r.success)
    total_time = sum(r.execution_time for r in results.values())
    avg_time = total_time / len(results) if results else 0

    logger.info("  平均任务执行时间: %.3fs", avg_time)
    logger.info("  累计执行时间: %.3fs (如串行执行需要这么久)", total_time)
    logger.info("  实际耗时: 见上方统计 (异步并发极大节省了时间)")

    executor.shutdown_all(wait=True)

    return collector.record_end(
        name=scene_name,
        results=results,
        executor_type="异步池",
        max_workers=50,
        queue_size=10000,
    )


def demo_callbacks_and_retries() -> DemoResult:
    """
    DEMO 4: 回调机制与自动重试

    场景说明：
    - 演示成功回调、失败回调
    - 演示可配置次数的自动重试机制
    - 任务在失败指定次数后才真正失败

    预期结果：
    - 任务会自动重试指定次数
    - 成功时调用 on_success 回调
    - 失败时调用 on_failure 回调
    """
    scene_name = "回调机制与自动重试"

    executor = ConcurrentExecutor(
        thread_config=ExecutorConfig(
            max_workers=5,
            queue_size=100,
            name="callback_demo",
            default_max_retries=2,
            retry_delay=0.3,
        )
    )

    collector.record_start(scene_name)

    call_counter: List[int] = [0]
    success_results: List[TaskResult[Any]] = []
    failure_results: List[TaskResult[Any]] = []

    def on_success_callback(result: TaskResult[Any]) -> None:
        """成功回调函数"""
        success_results.append(result)
        logger.info("  [成功回调] 任务 %s 成功: %s", result.task_id, result.result)

    def on_failure_callback(result: TaskResult[Any]) -> None:
        """失败回调函数"""
        failure_results.append(result)
        logger.info(
            "  [失败回调] 任务 %s 在 %d 次重试后仍失败",
            result.task_id,
            result.retry_count,
        )

    def flaky_task() -> str:
        """
        不稳定的任务函数

        前两次调用会失败，第三次才成功
        用于演示自动重试机制
        """
        call_counter[0] += 1
        if call_counter[0] < 3:
            raise ValueError(f"模拟失败 (第 {call_counter[0]} 次尝试)")
        return f"第 {call_counter[0]} 次尝试成功"

    logger.info("  提交不稳定任务，设置最大重试 3 次")
    logger.info("  (预期: 前 2 次失败，第 3 次成功)")

    task_id = executor.submit_thread(
        flaky_task,
        task_id="flaky-task-001",
        max_retries=3,
        on_success=on_success_callback,
        on_failure=on_failure_callback,
    )

    logger.info("  任务已提交: %s", task_id)

    results = executor.thread_pool.wait_all(timeout=10.0)

    result = results.get(task_id)
    if result:
        logger.info("")
        logger.info("  最终结果:")
        logger.info("    状态: %s", result.status.value)
        logger.info("    重试次数: %d", result.retry_count)
        if result.success:
            logger.info("    结果值: %s", result.result)
        else:
            logger.info("    错误信息: %s", result.error_message)

        logger.info("")
        logger.info("  回调执行情况:")
        logger.info("    成功回调调用次数: %d", len(success_results))
        logger.info("    失败回调调用次数: %d", len(failure_results))

    executor.shutdown_all(wait=True)

    return collector.record_end(
        name=scene_name,
        results=results,
        executor_type="线程池",
        max_workers=5,
        queue_size=100,
    )


def demo_task_dependency_chain() -> DemoResult:
    """
    DEMO 5: 任务依赖编排 - 顺序执行链

    场景说明：
    - 演示顺序执行链模式
    - 任务 A → 任务 B → 任务 C
    - 每个任务必须等待前一个任务完成

    预期结果：
    - 执行顺序严格为 A → B → C
    - 总耗时 ≈ 各任务耗时之和
    """
    scene_name = "任务依赖编排 - 顺序执行链"

    from executors import ConcurrentExecutor, ExecutorConfig
    from scheduler import TaskScheduler, ExecutorType

    collector.record_start(scene_name)

    execution_order: List[str] = []

    def task_a() -> str:
        """任务 A：数据准备"""
        logger.info("    [任务 A] 开始执行 (数据准备)")
        time.sleep(0.15)
        execution_order.append("A")
        logger.info("    [任务 A] 执行完成")
        return "data_from_a"

    def task_b() -> str:
        """任务 B：数据处理（依赖 A）"""
        logger.info("    [任务 B] 开始执行 (数据处理，依赖 A)")
        time.sleep(0.1)
        execution_order.append("B")
        logger.info("    [任务 B] 执行完成")
        return "data_from_b"

    def task_c() -> str:
        """任务 C：结果生成（依赖 B）"""
        logger.info("    [任务 C] 开始执行 (结果生成，依赖 B)")
        time.sleep(0.12)
        execution_order.append("C")
        logger.info("    [任务 C] 执行完成")
        return "data_from_c"

    executor = ConcurrentExecutor(
        thread_config=ExecutorConfig(max_workers=3, name="chain_demo")
    )

    scheduler = TaskScheduler(executor=executor)

    logger.info("")
    logger.info("  创建顺序执行链: A → B → C")
    logger.info("  (B 必须等待 A 完成，C 必须等待 B 完成)")

    group_id, task_ids = scheduler.add_sequential_chain(
        tasks=[
            (task_a, (), {}),
            (task_b, (), {}),
            (task_c, (), {}),
        ],
        executor_type=ExecutorType.THREAD,
    )

    logger.info("")
    logger.info("  任务组 ID: %s", group_id)
    logger.info("  任务顺序: %s", " → ".join(task_ids))
    logger.info("")
    logger.info("  等待任务链执行完成...")

    task_info = scheduler.wait_all(timeout=10.0)

    logger.info("")
    logger.info("  执行顺序验证:")
    logger.info("    实际执行顺序: %s", execution_order)
    logger.info("    预期执行顺序: ['A', 'B', 'C']")

    is_correct = execution_order == ["A", "B", "C"]
    logger.info("    验证结果: %s", "✓ 正确" if is_correct else "✗ 错误")

    logger.info("")
    logger.info("  任务执行详情:")
    for task_id, info in task_info.items():
        if info.result:
            status_icon = "✓" if info.result.success else "✗"
            logger.info(
                "    %s %s: %s -> %s",
                status_icon,
                task_id,
                info.status.value,
                info.result.result if info.result.success else info.result.error_message,
            )

    scheduler.shutdown(wait=True)

    results_dict: Dict[str, TaskResult[Any]] = {}
    for task_id, info in task_info.items():
        if info.result:
            results_dict[task_id] = info.result

    return collector.record_end(
        name=scene_name,
        results=results_dict,
        executor_type="调度器(线程)",
        max_workers=3,
        queue_size=0,
    )


def demo_parallel_then_join() -> DemoResult:
    """
    DEMO 6: 任务依赖编排 - 并行后汇聚

    场景说明：
    - 演示并行后汇聚模式 (Fan-out/Fan-in)
    - 并行任务: 同时获取用户数据、订单数据、产品数据
    - 汇聚任务: 等待所有并行任务完成后汇总结果

    预期结果：
    - 三个并行任务同时执行
    - 汇聚任务在最后执行
    - 总耗时 ≈ 最慢的并行任务耗时 + 汇聚任务耗时
    """
    scene_name = "任务依赖编排 - 并行后汇聚"

    from executors import ConcurrentExecutor, ExecutorConfig
    from scheduler import TaskScheduler, ExecutorType

    collector.record_start(scene_name)

    parallel_results: List[Tuple[str, Any]] = []

    def fetch_user_data() -> Dict[str, Any]:
        """并行任务 1：获取用户数据"""
        logger.info("    [并行任务 1] 从 API 获取用户数据...")
        time.sleep(0.2)
        result: Dict[str, Any] = {"user_id": 123, "name": "张三", "email": "zhangsan@example.com"}
        parallel_results.append(("user", result))
        logger.info("    [并行任务 1] 用户数据获取完成")
        return result

    def fetch_order_data() -> Dict[str, Any]:
        """并行任务 2：获取订单数据"""
        logger.info("    [并行任务 2] 从数据库获取订单数据...")
        time.sleep(0.15)
        result: Dict[str, Any] = {
            "order_id": 456,
            "items": ["iPhone 15", "MacBook Pro", "AirPods Pro"],
            "total_amount": 32997.00,
        }
        parallel_results.append(("order", result))
        logger.info("    [并行任务 2] 订单数据获取完成")
        return result

    def fetch_product_data() -> Dict[str, Any]:
        """并行任务 3：获取产品数据"""
        logger.info("    [并行任务 3] 从缓存获取产品数据...")
        time.sleep(0.1)
        result: Dict[str, Any] = {
            "product_id": 789,
            "name": "iPhone 15 Pro Max",
            "price": 9999.00,
            "stock": 100,
        }
        parallel_results.append(("product", result))
        logger.info("    [并行任务 3] 产品数据获取完成")
        return result

    def aggregate_results() -> Dict[str, Any]:
        """汇聚任务：汇总所有并行任务的结果"""
        logger.info("    [汇聚任务] 开始汇总所有并行任务结果...")
        time.sleep(0.05)

        aggregated: Dict[str, Any] = {}
        for key, value in parallel_results:
            aggregated[key] = value

        logger.info("    [汇聚任务] 已汇总 %d 个并行任务的结果", len(parallel_results))
        return aggregated

    executor = ConcurrentExecutor(
        thread_config=ExecutorConfig(max_workers=5, name="join_demo")
    )

    scheduler = TaskScheduler(executor=executor)

    logger.info("")
    logger.info("  创建并行后汇聚模式:")
    logger.info("    [并行任务 1, 2, 3] 同时执行 → [汇聚任务] 最后执行")
    logger.info("")

    group_id, parallel_task_ids, join_task_id = scheduler.add_parallel_then_join(
        parallel_tasks=[
            (fetch_user_data, (), {}),
            (fetch_order_data, (), {}),
            (fetch_product_data, (), {}),
        ],
        join_task=(aggregate_results, (), {}),
        parallel_executor=ExecutorType.THREAD,
        join_executor=ExecutorType.THREAD,
    )

    logger.info("  任务组 ID: %s", group_id)
    logger.info("  并行任务: %s", parallel_task_ids)
    logger.info("  汇聚任务: %s", join_task_id)
    logger.info("")
    logger.info("  等待所有任务执行完成...")

    task_info = scheduler.wait_all(timeout=10.0)

    logger.info("")
    logger.info("  执行详情:")

    join_result = task_info.get(join_task_id)
    if join_result and join_result.result and join_result.result.success:
        logger.info("")
        logger.info("  汇聚结果:")
        aggregated_data = join_result.result.result
        if isinstance(aggregated_data, dict):
            for key, value in aggregated_data.items():
                logger.info("    [%s]: %s", key, value)

    logger.info("")
    logger.info("  所有任务状态:")
    for task_id, info in task_info.items():
        if info.result:
            status_icon = "✓" if info.result.success else "✗"
            task_type = "汇聚" if task_id == join_task_id else "并行"
            logger.info("    %s [%s] %s: %s", status_icon, task_type, task_id, info.status.value)

    scheduler.shutdown(wait=True)

    results_dict: Dict[str, TaskResult[Any]] = {}
    for task_id, info in task_info.items():
        if info.result:
            results_dict[task_id] = info.result

    return collector.record_end(
        name=scene_name,
        results=results_dict,
        executor_type="调度器(线程)",
        max_workers=5,
        queue_size=0,
    )


def print_final_summary() -> None:
    """打印最终汇总信息"""
    summary = collector.get_summary()

    print("\n" + "=" * 80)
    print("  演 示 汇 总 报 告")
    print("=" * 80)
    print()
    print(f"  演示场景总数: {summary['total_scenarios']}")
    print(f"  总任务数: {summary['total_tasks']}")
    print(f"  成功任务数: {summary['total_success']}")
    print(f"  失败任务数: {summary['total_failure']}")
    print(f"  总体成功率: {summary['overall_success_rate']:.1f}%")
    print(f"  总耗时: {summary['total_duration']:.3f} 秒")
    print()


def main() -> None:
    """主函数：执行所有演示场景"""
    print_separator("统 一 并 发 执 行 器 演 示 程 序")
    print("  本程序演示三种并发模型在不同场景下的性能表现：")
    print("")
    print("  1. CPU 密集型任务  →  进程池（绕过 GIL，真正并行）")
    print("  2. IO 密集型任务   →  线程池（中等并发，开销适中）")
    print("  3. 高并发 IO 任务  →  异步协程池（极高并发，开销最小）")
    print("")
    print("  同时演示：")
    print("  • 任务依赖编排（顺序执行链、并行后汇聚）")
    print("  • 回调机制与自动重试")
    print("  • 统一日志、统一结果收集")
    print()

    demo_cpu_intensive_process_pool()
    demo_io_intensive_thread_pool()
    demo_high_concurrency_async_pool()
    demo_callbacks_and_retries()
    demo_task_dependency_chain()
    demo_parallel_then_join()

    collector.print_comparison_report()
    print_final_summary()

    print("\n" + "=" * 80)
    print("  演 示 完 成")
    print("=" * 80)
    print()
    print("  所有测试场景已执行完成。")
    print("  请查看上方日志获取详细执行信息和性能对比。")
    print()


if __name__ == "__main__":
    main()
