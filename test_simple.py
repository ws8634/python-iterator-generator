import time
import logging

from executors import (
    ConcurrentExecutor,
    ExecutorConfig
)

logging.basicConfig(
    level=logging.INFO,
    format='[%(asctime)s] [%(levelname)s] [%(name)s] - %(message)s'
)

logger = logging.getLogger("TestSimple")


def test_thread_pool():
    logger.info("=" * 60)
    logger.info("Testing Thread Pool")
    logger.info("=" * 60)
    
    executor = ConcurrentExecutor(
        thread_config=ExecutorConfig(
            max_workers=5,
            name="test_thread"
        )
    )
    
    def simple_task(n):
        time.sleep(0.1)
        return n * 2
    
    task_ids = []
    for i in range(5):
        tid = executor.submit_thread(
            simple_task,
            i,
            task_id=f"task-{i}"
        )
        task_ids.append(tid)
        logger.info(f"Submitted task {tid}")
    
    logger.info(f"Waiting for {len(task_ids)} tasks...")
    results = executor.thread_pool.wait_all(timeout=10.0)
    
    logger.info(f"Results count: {len(results)}")
    for task_id, result in results.items():
        logger.info(f"  {task_id}: success={result.success}, result={result.result}, time={result.execution_time:.3f}s")
    
    executor.shutdown_all()
    return len(results)


def test_process_pool():
    logger.info("=" * 60)
    logger.info("Testing Process Pool")
    logger.info("=" * 60)
    
    executor = ConcurrentExecutor(
        process_config=ExecutorConfig(
            max_workers=2,
            name="test_process"
        )
    )
    
    def cpu_task(n):
        result = 0
        for i in range(n * 1000):
            result += i
        return result
    
    task_ids = []
    for i in range(3):
        tid = executor.submit_process(
            cpu_task,
            i + 1,
            task_id=f"cpu-{i}"
        )
        task_ids.append(tid)
        logger.info(f"Submitted process task {tid}")
    
    logger.info(f"Waiting for {len(task_ids)} process tasks...")
    results = executor.process_pool.wait_all(timeout=30.0)
    
    logger.info(f"Results count: {len(results)}")
    for task_id, result in results.items():
        if result.success:
            logger.info(f"  {task_id}: success={result.success}, result={result.result}, time={result.execution_time:.3f}s")
        else:
            logger.info(f"  {task_id}: FAILED - {result.error_message}")
    
    executor.shutdown_all()
    return len(results)


def test_async_pool():
    logger.info("=" * 60)
    logger.info("Testing Async Pool")
    logger.info("=" * 60)
    
    executor = ConcurrentExecutor(
        async_config=ExecutorConfig(
            max_workers=10,
            name="test_async"
        )
    )
    
    import asyncio
    
    async def async_task(n):
        await asyncio.sleep(0.1)
        return n * 3
    
    task_ids = []
    for i in range(5):
        tid = executor.submit_async(
            async_task,
            i,
            task_id=f"async-{i}"
        )
        task_ids.append(tid)
        logger.info(f"Submitted async task {tid}")
    
    logger.info(f"Waiting for {len(task_ids)} async tasks...")
    results = executor.async_pool.wait_all(timeout=10.0)
    
    logger.info(f"Results count: {len(results)}")
    for task_id, result in results.items():
        logger.info(f"  {task_id}: success={result.success}, result={result.result}, time={result.execution_time:.3f}s")
    
    executor.shutdown_all()
    return len(results)


def main():
    logger.info("\n" + "=" * 60)
    logger.info("SIMPLE EXECUTOR TEST")
    logger.info("=" * 60 + "\n")
    
    thread_count = test_thread_pool()
    logger.info(f"\nThread Pool: {thread_count} results collected\n")
    
    time.sleep(1)
    
    process_count = test_process_pool()
    logger.info(f"\nProcess Pool: {process_count} results collected\n")
    
    time.sleep(1)
    
    async_count = test_async_pool()
    logger.info(f"\nAsync Pool: {async_count} results collected\n")
    
    logger.info("=" * 60)
    logger.info("SUMMARY")
    logger.info("=" * 60)
    logger.info(f"Thread Pool:  {thread_count}/5 results")
    logger.info(f"Process Pool: {process_count}/3 results")
    logger.info(f"Async Pool:   {async_count}/5 results")


if __name__ == "__main__":
    main()
