import logging
import time
from typing import List, Dict, Any

logging.basicConfig(
    level=logging.INFO,
    format='[%(asctime)s] [%(levelname)s] [%(name)s] - %(message)s'
)

logger = logging.getLogger("TestScheduler")


def demo_sequential_chain():
    logger.info("=" * 60)
    logger.info("Testing Sequential Chain")
    logger.info("=" * 60)
    
    from executors import ConcurrentExecutor, ExecutorConfig
    from scheduler import TaskScheduler, ExecutorType
    
    results = []
    
    def step_1():
        logger.info("  Step 1: Starting")
        time.sleep(0.1)
        results.append(1)
        logger.info("  Step 1: Completed")
        return "Step 1 done"
    
    def step_2():
        logger.info("  Step 2: Starting (depends on Step 1)")
        time.sleep(0.1)
        results.append(2)
        logger.info("  Step 2: Completed")
        return "Step 2 done"
    
    def step_3():
        logger.info("  Step 3: Starting (depends on Step 2)")
        time.sleep(0.1)
        results.append(3)
        logger.info("  Step 3: Completed")
        return "Step 3 done"
    
    executor = ConcurrentExecutor(
        thread_config=ExecutorConfig(max_workers=3, name="sched_thread")
    )
    
    scheduler = TaskScheduler(executor=executor)
    
    group_id, task_ids = scheduler.add_sequential_chain(
        tasks=[
            (step_1, (), {}),
            (step_2, (), {}),
            (step_3, (), {}),
        ],
        executor_type=ExecutorType.THREAD
    )
    
    logger.info(f"  Added chain {group_id} with tasks: {task_ids}")
    
    logger.info("  Waiting for all tasks to complete...")
    task_info = scheduler.wait_all(timeout=10.0)
    
    logger.info(f"  Results order: {results}")
    logger.info(f"  Expected: [1, 2, 3]")
    logger.info(f"  Match: {results == [1, 2, 3]}")
    
    for task_id, info in task_info.items():
        if info.result:
            logger.info(f"    {task_id}: {info.status.value} -> {info.result.result}")
    
    scheduler.shutdown(wait=True)
    logger.info("")
    return results == [1, 2, 3]


def demo_parallel_then_join():
    logger.info("=" * 60)
    logger.info("Testing Parallel-then-Join (Fan-out/Fan-in)")
    logger.info("=" * 60)
    
    from executors import ConcurrentExecutor, ExecutorConfig
    from scheduler import TaskScheduler, ExecutorType
    
    def parallel_task_1():
        logger.info("  Parallel Task 1: Starting")
        time.sleep(0.2)
        logger.info("  Parallel Task 1: Completed")
        return 10
    
    def parallel_task_2():
        logger.info("  Parallel Task 2: Starting")
        time.sleep(0.15)
        logger.info("  Parallel Task 2: Completed")
        return 20
    
    def parallel_task_3():
        logger.info("  Parallel Task 3: Starting")
        time.sleep(0.25)
        logger.info("  Parallel Task 3: Completed")
        return 30
    
    def join_task(results_list=None):
        logger.info("  Join Task: Starting (summing all parallel results)")
        
        from scheduler import Aggregator
        
        if results_list is None:
            results_list = [10, 20, 30]
        
        total = sum(results_list)
        logger.info(f"  Join Task: Sum = {total}")
        return total
    
    executor = ConcurrentExecutor(
        thread_config=ExecutorConfig(max_workers=5, name="join_thread")
    )
    
    scheduler = TaskScheduler(executor=executor)
    
    group_id, parallel_task_ids, join_task_id = scheduler.add_parallel_then_join(
        parallel_tasks=[
            (parallel_task_1, (), {}),
            (parallel_task_2, (), {}),
            (parallel_task_3, (), {}),
        ],
        join_task=(join_task, ([10, 20, 30],), {}),
        parallel_executor=ExecutorType.THREAD,
        join_executor=ExecutorType.THREAD
    )
    
    logger.info(f"  Added fan-out pattern {group_id}")
    logger.info(f"    Parallel tasks: {parallel_task_ids}")
    logger.info(f"    Join task: {join_task_id}")
    
    logger.info("  Waiting for all tasks to complete...")
    task_info = scheduler.wait_all(timeout=10.0)
    
    for task_id, info in task_info.items():
        if info.result:
            logger.info(f"    {task_id}: {info.status.value} -> {info.result.result}")
    
    join_result = task_info.get(join_task_id)
    if join_result and join_result.result:
        expected = 60
        actual = join_result.result.result
        logger.info(f"  Join result: {actual} (expected: {expected})")
        logger.info(f"  Match: {actual == expected}")
        success = actual == expected
    else:
        logger.error("  Join task did not complete!")
        success = False
    
    scheduler.shutdown(wait=True)
    logger.info("")
    return success


def demo_task_dependencies():
    logger.info("=" * 60)
    logger.info("Testing Task Dependencies (Explicit)")
    logger.info("=" * 60)
    
    from executors import ConcurrentExecutor, ExecutorConfig
    from scheduler import TaskScheduler, ExecutorType
    
    execution_order = []
    
    def task_a():
        logger.info("  Task A: Starting")
        time.sleep(0.1)
        execution_order.append("A")
        logger.info("  Task A: Completed")
        return "Result A"
    
    def task_b():
        logger.info("  Task B: Starting (depends on A)")
        time.sleep(0.1)
        execution_order.append("B")
        logger.info("  Task B: Completed")
        return "Result B"
    
    def task_c():
        logger.info("  Task C: Starting (depends on A)")
        time.sleep(0.1)
        execution_order.append("C")
        logger.info("  Task C: Completed")
        return "Result C"
    
    def task_d():
        logger.info("  Task D: Starting (depends on B and C)")
        time.sleep(0.1)
        execution_order.append("D")
        logger.info("  Task D: Completed")
        return "Result D"
    
    executor = ConcurrentExecutor(
        thread_config=ExecutorConfig(max_workers=4, name="dep_thread")
    )
    
    scheduler = TaskScheduler(executor=executor)
    
    task_a_id = scheduler.add_task(
        task_a,
        executor_type=ExecutorType.THREAD
    )
    
    task_b_id = scheduler.add_task(
        task_b,
        dependencies=[task_a_id],
        executor_type=ExecutorType.THREAD
    )
    
    task_c_id = scheduler.add_task(
        task_c,
        dependencies=[task_a_id],
        executor_type=ExecutorType.THREAD
    )
    
    task_d_id = scheduler.add_task(
        task_d,
        dependencies=[task_b_id, task_c_id],
        executor_type=ExecutorType.THREAD
    )
    
    logger.info(f"  Task A: {task_a_id}")
    logger.info(f"  Task B: {task_b_id} (depends on A)")
    logger.info(f"  Task C: {task_c_id} (depends on A)")
    logger.info(f"  Task D: {task_d_id} (depends on B and C)")
    
    logger.info("  Waiting for all tasks to complete...")
    task_info = scheduler.wait_all(timeout=10.0)
    
    logger.info(f"  Execution order: {execution_order}")
    logger.info("  Expected: A first, then B and C in any order, then D last")
    
    a_idx = execution_order.index("A") if "A" in execution_order else -1
    b_idx = execution_order.index("B") if "B" in execution_order else -1
    c_idx = execution_order.index("C") if "C" in execution_order else -1
    d_idx = execution_order.index("D") if "D" in execution_order else -1
    
    valid_order = (
        a_idx != -1 and 
        b_idx != -1 and 
        c_idx != -1 and 
        d_idx != -1 and
        a_idx < b_idx and 
        a_idx < c_idx and 
        b_idx < d_idx and 
        c_idx < d_idx
    )
    
    logger.info(f"  Valid dependency order: {valid_order}")
    
    for task_id, info in task_info.items():
        if info.result:
            logger.info(f"    {task_id}: {info.status.value} -> {info.result.result}")
    
    scheduler.shutdown(wait=True)
    logger.info("")
    return valid_order


def main():
    logger.info("\n" + "=" * 60)
    logger.info("TASK SCHEDULER DEMO")
    logger.info("=" * 60 + "\n")
    
    success_count = 0
    total_count = 3
    
    if demo_sequential_chain():
        success_count += 1
    time.sleep(0.5)
    
    if demo_parallel_then_join():
        success_count += 1
    time.sleep(0.5)
    
    if demo_task_dependencies():
        success_count += 1
    
    logger.info("=" * 60)
    logger.info("SCHEDULER TEST SUMMARY")
    logger.info("=" * 60)
    logger.info(f"  Passed: {success_count}/{total_count}")
    
    if success_count == total_count:
        logger.info("  All tests passed!")
    else:
        logger.warning("  Some tests failed!")


if __name__ == "__main__":
    main()
