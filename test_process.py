import logging
import time
import concurrent.futures
import pickle

from tasks import CPUTasks

logging.basicConfig(
    level=logging.INFO,
    format='[%(asctime)s] [%(levelname)s] [%(name)s] [%(process)d] - %(message)s'
)

logger = logging.getLogger("TestProcess")


def test_pickle():
    logger.info("=" * 60)
    logger.info("Testing if tasks can be pickled")
    logger.info("=" * 60)
    
    tasks_to_test = [
        ("fibonacci_task", CPUTasks.fibonacci_task, (35,)),
        ("prime_check_task", CPUTasks.prime_check_task, (1000003,)),
        ("heavy_math_task", CPUTasks.heavy_math_task, (500000,)),
    ]
    
    for name, func, args in tasks_to_test:
        try:
            pickled_func = pickle.dumps(func)
            pickled_args = pickle.dumps(args)
            logger.info(f"  %s: Function pickleable = True, args pickleable = True", name)
            logger.info(f"    Function size: %d bytes", len(pickled_func))
        except Exception as e:
            logger.error(f"  %s: FAILED to pickle - %s", name, e)
    
    logger.info("")


def test_direct_process_pool():
    logger.info("=" * 60)
    logger.info("Testing direct ProcessPoolExecutor (no wrapper)")
    logger.info("=" * 60)
    
    def process_wrapper(func, args, kwargs, task_id):
        result = func(*args, **kwargs)
        return (task_id, result)
    
    executor = concurrent.futures.ProcessPoolExecutor(max_workers=2)
    
    futures = []
    
    for i in range(3):
        if i == 0:
            func = CPUTasks.fibonacci_task
            args = (35,)
        elif i == 1:
            func = CPUTasks.prime_check_task
            args = (1000003,)
        else:
            func = CPUTasks.heavy_math_task
            args = (500000,)
        
        try:
            future = executor.submit(
                process_wrapper,
                func, args, {}, f"test-{i}"
            )
            futures.append((f"test-{i}", future))
            logger.info(f"  Submitted test-%d", i)
        except Exception as e:
            logger.error(f"  Failed to submit test-%d: %s", i, e)
    
    logger.info(f"  Waiting for %d futures...", len(futures))
    
    for task_id, future in futures:
        try:
            result_task_id, result = future.result(timeout=30)
            logger.info(f"  %s completed: %s", task_id, result)
        except Exception as e:
            logger.error(f"  %s failed: %s", task_id, e)
    
    executor.shutdown(wait=True)
    logger.info("")


def test_process_pool_with_executor():
    logger.info("=" * 60)
    logger.info("Testing with our ConcurrentExecutor")
    logger.info("=" * 60)
    
    from executors import ConcurrentExecutor, ExecutorConfig
    
    executor = ConcurrentExecutor(
        process_config=ExecutorConfig(
            max_workers=2,
            name="test_process_executor"
        )
    )
    
    task_ids = []
    
    for i in range(3):
        if i == 0:
            tid = executor.submit_process(
                CPUTasks.fibonacci_task,
                35,
                task_id=f"exec-fib-{i}"
            )
        elif i == 1:
            tid = executor.submit_process(
                CPUTasks.prime_check_task,
                1000003,
                task_id=f"exec-prime-{i}"
            )
        else:
            tid = executor.submit_process(
                CPUTasks.heavy_math_task,
                500000,
                task_id=f"exec-math-{i}"
            )
        
        task_ids.append(tid)
        logger.info(f"  Submitted: %s", tid)
    
    logger.info(f"  Checking _futures: %s", executor.process_pool._futures.keys())
    logger.info(f"  Waiting for results...")
    
    time.sleep(1.0)
    
    logger.info(f"  Current _results: %s", executor.process_pool.get_all_results().keys())
    
    results = executor.process_pool.wait_all(timeout=60.0)
    
    logger.info(f"  Final results count: %d", len(results))
    
    for task_id, result in results.items():
        if result.success:
            logger.info(f"  %s: SUCCESS - result = %s, time = %.3fs",
                       task_id, result.result, result.execution_time)
        else:
            logger.error(f"  %s: FAILED - %s (retries: %d)",
                        task_id, result.error_message, result.retry_count)
    
    executor.shutdown_all(wait=True)
    logger.info("")


def main():
    logger.info("\n" + "=" * 60)
    logger.info("PROCESS POOL DEBUG TEST")
    logger.info("=" * 60 + "\n")
    
    test_pickle()
    time.sleep(0.5)
    
    test_direct_process_pool()
    time.sleep(0.5)
    
    test_process_pool_with_executor()
    
    logger.info("=" * 60)
    logger.info("DEBUG COMPLETE")
    logger.info("=" * 60)


if __name__ == "__main__":
    main()
