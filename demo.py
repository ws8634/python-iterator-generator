import logging
import time
from datetime import datetime
from typing import Dict, List, Any

from executors import (
    ConcurrentExecutor,
    ExecutorConfig,
    TaskResult
)
from tasks import (
    CPUTasks,
    IOTasks,
    AsyncIOTasks
)

logging.basicConfig(
    level=logging.INFO,
    format='[%(asctime)s] [%(levelname)s] [%(name)s] [%(process)d] - %(message)s'
)

logger = logging.getLogger("MainDemo")


class ResultCollector:
    def __init__(self):
        self._results: Dict[str, TaskResult] = {}
        self._start_times: Dict[str, float] = {}
    
    def record_start(self, name: str) -> None:
        self._start_times[name] = time.time()
        logger.info(f"=== Starting: %s ===", name)
    
    def record_end(self, name: str, results: Dict[str, TaskResult]) -> float:
        end_time = time.time()
        duration = end_time - self._start_times.get(name, end_time)
        self._results[name] = results
        
        success_count = sum(1 for r in results.values() if r.success)
        total_count = len(results)
        
        logger.info(f"=== Completed: %s ===", name)
        logger.info(f"  Duration: %.3fs", duration)
        logger.info(f"  Success: %d/%d", success_count, total_count)
        if total_count > 0:
            logger.info(f"  Success Rate: %.1f%%", (success_count / total_count * 100))
        
        return duration


collector = ResultCollector()


def print_separator(title: str = "") -> None:
    print("\n" + "=" * 80)
    if title:
        print(f"  {title}")
        print("=" * 80)
    print()


def demo_cpu_intensive_process_pool() -> float:
    print_separator("DEMO 1: CPU Intensive Tasks - Process Pool")
    
    executor = ConcurrentExecutor(
        process_config=ExecutorConfig(
            max_workers=4,
            name="cpu_process_pool"
        )
    )
    
    collector.record_start("CPU Intensive (Process Pool)")
    
    task_count = 6
    task_ids = []
    
    for i in range(task_count):
        if i % 3 == 0:
            n = 35 + (i % 3)
            tid = executor.submit_process(
                CPUTasks.fibonacci_task,
                n,
                task_id=f"cpu-fib-{i}"
            )
        elif i % 3 == 1:
            num = 1000003 + i * 10000
            tid = executor.submit_process(
                CPUTasks.prime_check_task,
                num,
                task_id=f"cpu-prime-{i}"
            )
        else:
            iterations = 500000 + i * 100000
            tid = executor.submit_process(
                CPUTasks.heavy_math_task,
                iterations,
                task_id=f"cpu-math-{i}"
            )
        
        task_ids.append(tid)
        logger.info(f"Submitted CPU task %s", tid)
    
    logger.info(f"Waiting for %d CPU tasks to complete...", task_count)
    
    import concurrent.futures
    time.sleep(0.5)
    
    results = executor.process_pool.wait_all(timeout=60.0)
    
    for task_id, result in results.items():
        if result.success:
            logger.info(f"  %s: result = %s, time = %.3fs",
                       task_id, result.result, result.execution_time)
        else:
            logger.error(f"  %s: FAILED - %s", task_id, result.error_message)
    
    executor.shutdown_all(wait=True)
    
    duration = collector.record_end("CPU Intensive (Process Pool)", results)
    
    return duration


def demo_io_intensive_thread_pool() -> float:
    print_separator("DEMO 2: IO Intensive Tasks - Thread Pool")
    
    executor = ConcurrentExecutor(
        thread_config=ExecutorConfig(
            max_workers=10,
            name="io_thread_pool"
        )
    )
    
    collector.record_start("IO Intensive (Thread Pool)")
    
    task_count = 20
    task_ids = []
    
    for i in range(task_count):
        if i % 4 == 0:
            delay = 100 + (i % 5) * 20
            tid = executor.submit_thread(
                IOTasks.read_file_task,
                f"/data/file_{i}.txt",
                delay,
                task_id=f"io-read-{i}"
            )
        elif i % 4 == 1:
            delay = 150 + (i % 5) * 30
            tid = executor.submit_thread(
                IOTasks.write_file_task,
                f"/output/file_{i}.txt",
                f"Content {i}" * 10,
                delay,
                task_id=f"io-write-{i}"
            )
        elif i % 4 == 2:
            delay = 200 + (i % 5) * 40
            tid = executor.submit_thread(
                IOTasks.http_request_task,
                f"https://api.example.com/resource/{i}",
                delay,
                task_id=f"io-http-{i}"
            )
        else:
            delay = 250 + (i % 5) * 50
            tid = executor.submit_thread(
                IOTasks.db_query_task,
                f"SELECT * FROM table_{i}",
                delay,
                task_id=f"io-db-{i}"
            )
        
        task_ids.append(tid)
    
    logger.info(f"Waiting for %d IO tasks to complete...", task_count)
    results = executor.thread_pool.wait_all(timeout=30.0)
    
    success_count = sum(1 for r in results.values() if r.success)
    total_time = sum(r.execution_time for r in results.values())
    avg_time = total_time / len(results) if results else 0
    
    logger.info(f"Average task execution time: %.3fs", avg_time)
    
    executor.shutdown_all(wait=True)
    
    duration = collector.record_end("IO Intensive (Thread Pool)", results)
    
    return duration


def demo_high_concurrency_async_pool() -> float:
    print_separator("DEMO 3: High Concurrency IO - Async Pool")
    
    executor = ConcurrentExecutor(
        async_config=ExecutorConfig(
            max_workers=50,
            name="async_pool"
        )
    )
    
    collector.record_start("High Concurrency IO (Async Pool)")
    
    task_count = 50
    task_ids = []
    
    endpoints = [
        "/api/users",
        "/api/orders",
        "/api/products"
    ]
    
    for i in range(task_count):
        endpoint = endpoints[i % 3]
        params = {"id": i, "page": i % 10}
        delay = 50 + (i % 20) * 10
        
        tid = executor.submit_async(
            AsyncIOTasks.api_call,
            endpoint,
            params,
            delay,
            task_id=f"async-api-{i}"
        )
        task_ids.append(tid)
    
    logger.info(f"Submitted %d async tasks, waiting...", task_count)
    results = executor.async_pool.wait_all(timeout=30.0)
    
    success_count = sum(1 for r in results.values() if r.success)
    total_time = sum(r.execution_time for r in results.values())
    avg_time = total_time / len(results) if results else 0
    
    logger.info(f"Average async task execution time: %.3fs", avg_time)
    
    executor.shutdown_all(wait=True)
    
    duration = collector.record_end("High Concurrency IO (Async Pool)", results)
    
    return duration


def demo_callbacks_and_retries() -> float:
    print_separator("DEMO 4: Callbacks and Retry Mechanism")
    
    executor = ConcurrentExecutor(
        thread_config=ExecutorConfig(
            max_workers=5,
            name="callback_demo",
            default_max_retries=2,
            retry_delay=0.3
        )
    )
    
    collector.record_start("Callbacks and Retries")
    
    call_count = [0]
    success_results = []
    failure_results = []
    
    def on_success_callback(result: TaskResult):
        success_results.append(result)
        logger.info(f"[SUCCESS CALLBACK] Task %s succeeded: %s", result.task_id, result.result)
    
    def on_failure_callback(result: TaskResult):
        failure_results.append(result)
        logger.info(f"[FAILURE CALLBACK] Task %s failed after %d retries", 
                       result.task_id, result.retry_count)
    
    def flaky_task():
        call_count[0] += 1
        if call_count[0] < 3:
            raise ValueError(f"Simulated failure (attempt {call_count[0]})")
        return f"Success on attempt {call_count[0]}"
    
    task_id = executor.submit_thread(
        flaky_task,
        task_id="flaky-task-001",
        max_retries=3,
        on_success=on_success_callback,
        on_failure=on_failure_callback
    )
    
    logger.info(f"Submitted flaky task %s with 3 retries", task_id)
    
    results = executor.thread_pool.wait_all(timeout=10.0)
    
    result = results.get(task_id)
    if result:
        logger.info(f"Final result: %s", result.status.value)
        logger.info(f"  Retry count: %d", result.retry_count)
        if result.success:
            logger.info(f"  Result: %s", result.result)
        else:
            logger.info(f"  Error: %s", result.error_message)
    
    executor.shutdown_all(wait=True)
    
    duration = collector.record_end("Callbacks and Retries", results)
    
    return duration


def print_comparison_summary(
    cpu_duration: float,
    io_thread_duration: float,
    async_duration: float
) -> None:
    print_separator("EXECUTION COMPARISON SUMMARY")
    
    print("┌" + "─" * 76 + "┐")
    print("│" + " " * 30 + "PERFORMANCE COMPARISON" + " " * 27 + "│")
    print("├" + "─" * 76 + "┤")
    print(f"│ {'Test Case':<30} │ {'Duration':<12} │ {'Tasks':<8} │ {'Workers':<8} │")
    print("├" + "─" * 32 + "┼" + "─" * 14 + "┼" + "─" * 10 + "┼" + "─" * 10 + "┤")
    print(f"│ CPU Intensive (Process)    │ {cpu_duration:>10.3f}s │ {'6':>8} │ {'4':>8} │")
    print(f"│ IO Intensive (Thread)      │ {io_thread_duration:>10.3f}s │ {'20':>8} │ {'10':>8} │")
    print(f"│ High Concurrency (Async)   │ {async_duration:>10.3f}s │ {'50':>8} │ {'50':>8} │")
    print("└" + "─" * 76 + "┘")
    
    print()
    print("=" * 80)
    print("KEY OBSERVATIONS:")
    print("=" * 80)
    print()
    print("1. CPU Intensive Tasks:")
    print("   - Best handled by Process Pool (bypasses GIL)")
    print("   - True parallel execution on multiple CPU cores")
    print(f"   - Total time: {cpu_duration:.3f}s for 6 CPU-bound tasks")
    print()
    
    print("2. IO Intensive Tasks (Thread Pool):")
    print("   - Good for moderate concurrency")
    print("   - Threads have overhead (memory, context switching)")
    print(f"   - Total time: {io_thread_duration:.3f}s for 20 IO-bound tasks")
    print()
    
    print("3. High Concurrency IO (Async Pool):")
    print("   - Best for very high concurrency (50+ tasks)")
    print("   - Single thread with event loop, minimal overhead")
    print("   - Tasks yield control during IO waits")
    print(f"   - Total time: {async_duration:.3f}s for 50 async tasks")
    print()
    
    print("=" * 80)
    print("WHEN TO USE WHICH:")
    print("=" * 80)
    print()
    print("  Process Pool:    CPU-bound tasks (math, data processing, ML inference)")
    print("  Thread Pool:     IO-bound tasks with moderate concurrency (< 50)")
    print("  Async Pool:      IO-bound tasks with HIGH concurrency (> 50)")
    print("                   (HTTP requests, database queries, API calls)")
    print()


def demo_task_dependency_chain() -> float:
    print_separator("DEMO 5: Task Dependency Chain (Sequential)")
    
    from executors import ConcurrentExecutor, ExecutorConfig
    from scheduler import TaskScheduler, ExecutorType
    
    collector.record_start("Task Dependency Chain")
    
    execution_order = []
    
    def task_a():
        logger.info("  [Chain] Task A: Starting (data preparation)")
        time.sleep(0.15)
        execution_order.append("A")
        logger.info("  [Chain] Task A: Completed")
        return "data_from_a"
    
    def task_b():
        logger.info("  [Chain] Task B: Starting (depends on A - data processing)")
        time.sleep(0.1)
        execution_order.append("B")
        logger.info("  [Chain] Task B: Completed")
        return "data_from_b"
    
    def task_c():
        logger.info("  [Chain] Task C: Starting (depends on B - result generation)")
        time.sleep(0.12)
        execution_order.append("C")
        logger.info("  [Chain] Task C: Completed")
        return "data_from_c"
    
    executor = ConcurrentExecutor(
        thread_config=ExecutorConfig(max_workers=3, name="chain_demo")
    )
    
    scheduler = TaskScheduler(executor=executor)
    
    group_id, task_ids = scheduler.add_sequential_chain(
        tasks=[
            (task_a, (), {}),
            (task_b, (), {}),
            (task_c, (), {}),
        ],
        executor_type=ExecutorType.THREAD
    )
    
    logger.info(f"  Added chain {group_id} with tasks: {task_ids}")
    logger.info("  Tasks will execute in order: A -> B -> C")
    
    task_info = scheduler.wait_all(timeout=10.0)
    
    logger.info(f"  Execution order: {execution_order}")
    logger.info(f"  Expected: ['A', 'B', 'C']")
    
    success_count = sum(1 for info in task_info.values() if info.result and info.result.success)
    total_count = len(task_info)
    
    for task_id, info in task_info.items():
        if info.result:
            logger.info(f"    {task_id}: {info.status.value} -> {info.result.result}")
    
    scheduler.shutdown(wait=True)
    
    duration = collector.record_end("Task Dependency Chain", {
        tid: info.result for tid, info in task_info.items() if info.result
    })
    
    return duration


def demo_parallel_then_join() -> float:
    print_separator("DEMO 6: Parallel-then-Join (Fan-out/Fan-in)")
    
    from executors import ConcurrentExecutor, ExecutorConfig
    from scheduler import TaskScheduler, ExecutorType
    
    collector.record_start("Parallel-then-Join")
    
    parallel_results = []
    
    def fetch_user_data():
        logger.info("  [Parallel] Task 1: Fetching user data from API")
        time.sleep(0.2)
        result = {"user_id": 123, "name": "John Doe"}
        parallel_results.append(("user", result))
        logger.info("  [Parallel] Task 1: Completed")
        return result
    
    def fetch_order_data():
        logger.info("  [Parallel] Task 2: Fetching order data from database")
        time.sleep(0.15)
        result = {"order_id": 456, "items": ["item1", "item2"]}
        parallel_results.append(("order", result))
        logger.info("  [Parallel] Task 2: Completed")
        return result
    
    def fetch_product_data():
        logger.info("  [Parallel] Task 3: Fetching product data from cache")
        time.sleep(0.1)
        result = {"product_id": 789, "price": 99.99}
        parallel_results.append(("product", result))
        logger.info("  [Parallel] Task 3: Completed")
        return result
    
    def aggregate_results():
        logger.info("  [Join] Task 4: Aggregating all parallel results")
        time.sleep(0.05)
        
        aggregated = {}
        for key, value in parallel_results:
            aggregated[key] = value
        
        logger.info(f"  [Join] Task 4: Aggregated {len(parallel_results)} results")
        return aggregated
    
    executor = ConcurrentExecutor(
        thread_config=ExecutorConfig(max_workers=5, name="join_demo")
    )
    
    scheduler = TaskScheduler(executor=executor)
    
    group_id, parallel_task_ids, join_task_id = scheduler.add_parallel_then_join(
        parallel_tasks=[
            (fetch_user_data, (), {}),
            (fetch_order_data, (), {}),
            (fetch_product_data, (), {}),
        ],
        join_task=(aggregate_results, (), {}),
        parallel_executor=ExecutorType.THREAD,
        join_executor=ExecutorType.THREAD
    )
    
    logger.info(f"  Added fan-out pattern {group_id}")
    logger.info(f"    Parallel tasks: {parallel_task_ids}")
    logger.info(f"    Join task: {join_task_id}")
    logger.info("  Parallel tasks will execute concurrently, then join task will execute")
    
    task_info = scheduler.wait_all(timeout=10.0)
    
    success_count = sum(1 for info in task_info.values() if info.result and info.result.success)
    total_count = len(task_info)
    
    join_result = task_info.get(join_task_id)
    if join_result and join_result.result:
        logger.info(f"  Join result: {join_result.result.result}")
    
    for task_id, info in task_info.items():
        if info.result:
            logger.info(f"    {task_id}: {info.status.value}")
    
    scheduler.shutdown(wait=True)
    
    duration = collector.record_end("Parallel-then-Join", {
        tid: info.result for tid, info in task_info.items() if info.result
    })
    
    return duration


def main():
    print_separator("CONCURRENT EXECUTOR DEMO SUITE")
    print("  This demo showcases three concurrency models in Python:")
    print("  1. Process Pool - for CPU intensive tasks")
    print("  2. Thread Pool - for IO intensive tasks")
    print("  3. Async Pool - for high concurrency IO tasks")
    print("  4. Task Scheduler - for dependency orchestration")
    print()
    
    cpu_duration = demo_cpu_intensive_process_pool()
    io_thread_duration = demo_io_intensive_thread_pool()
    async_duration = demo_high_concurrency_async_pool()
    demo_callbacks_and_retries()
    demo_task_dependency_chain()
    demo_parallel_then_join()
    
    print_comparison_summary(
        cpu_duration=cpu_duration,
        io_thread_duration=io_thread_duration,
        async_duration=async_duration
    )
    
    print_separator("DEMO COMPLETE")
    print("All test scenarios have been executed.")
    print("Check the logs above for detailed execution information.")
    print()


if __name__ == "__main__":
    main()
