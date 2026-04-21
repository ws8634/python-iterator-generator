import asyncio
import concurrent.futures
import functools
import logging
import threading
import time
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import (
    Any, Callable, Dict, Generic, List, Optional,
    Tuple, TypeVar, Union
)

T = TypeVar('T')
R = TypeVar('R')

logging.basicConfig(
    level=logging.INFO,
    format='[%(asctime)s] [%(levelname)s] [%(name)s] - %(message)s'
)


class TaskStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    CANCELLED = "cancelled"
    TIMEOUT = "timeout"


@dataclass
class TaskResult(Generic[R]):
    task_id: str
    status: TaskStatus
    result: Optional[R] = None
    exception: Optional[Exception] = None
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    execution_time: float = 0.0
    retry_count: int = 0
    error_message: str = ""
    
    @property
    def success(self) -> bool:
        return self.status == TaskStatus.SUCCESS


@dataclass
class ExecutorConfig:
    max_workers: int = 4
    queue_size: int = 1000
    default_timeout: Optional[float] = None
    default_max_retries: int = 0
    retry_delay: float = 1.0
    name: str = "executor"


class BaseExecutor(ABC):
    def __init__(self, config: ExecutorConfig):
        self.config = config
        self.logger = logging.getLogger(f"{config.name}")
        self._lock = threading.Lock()
        self._results: Dict[str, TaskResult] = {}
        self._completed_callbacks: Dict[str, Callable] = {}
        self._failure_callbacks: Dict[str, Callable] = {}
        self._is_running = False
        self._is_shutting_down = False
        self._completed_count = 0
        self._failed_count = 0
        self._start_time: Optional[datetime] = None
        self._task_count = 0
    
    @abstractmethod
    def submit(
        self,
        func: Callable[..., R],
        *args,
        task_id: Optional[str] = None,
        timeout: Optional[float] = None,
        max_retries: int = 0,
        on_success: Optional[Callable[[TaskResult[R]], None]] = None,
        on_failure: Optional[Callable[[TaskResult[R]], None]] = None,
        **kwargs
    ) -> str:
        pass
    
    @abstractmethod
    def submit_batch(
        self,
        tasks: List[Tuple[Callable, Tuple, Dict]],
        timeout: Optional[float] = None,
        max_retries: int = 0
    ) -> List[str]:
        pass
    
    @abstractmethod
    def get_result(self, task_id: str, timeout: Optional[float] = None) -> TaskResult:
        pass
    
    @abstractmethod
    def wait_all(self, timeout: Optional[float] = None) -> Dict[str, TaskResult]:
        pass
    
    @abstractmethod
    def shutdown(self, wait: bool = True, force: bool = False) -> None:
        pass
    
    def _generate_task_id(self) -> str:
        return f"task-{uuid.uuid4().hex[:8]}"
    
    def _log_task_result(self, result: TaskResult) -> None:
        if result.success:
            self.logger.info(
                f"Task {result.task_id} completed in {result.execution_time:.3f}s"
            )
        else:
            self.logger.error(
                f"Task {result.task_id} failed after {result.retry_count} retries: {result.error_message}"
            )
    
    def _update_stats(self, result: TaskResult) -> None:
        if result.success:
            self._completed_count += 1
        else:
            self._failed_count += 1
    
    def _handle_result(self, result: TaskResult) -> None:
        with self._lock:
            self._results[result.task_id] = result
        
        self._update_stats(result)
        self._log_task_result(result)
        
        if result.success:
            callback = self._completed_callbacks.pop(result.task_id, None)
            if callback:
                try:
                    callback(result)
                except Exception as e:
                    self.logger.error(f"Success callback failed: {e}")
        else:
            callback = self._failure_callbacks.pop(result.task_id, None)
            if callback:
                try:
                    callback(result)
                except Exception as e:
                    self.logger.error(f"Failure callback failed: {e}")
    
    def get_stats(self) -> Dict[str, Any]:
        total = self._completed_count + self._failed_count
        total_time = 0.0
        if self._start_time:
            total_time = (datetime.now() - self._start_time).total_seconds()
        
        return {
            "executor": self.config.name,
            "total_tasks": self._task_count,
            "completed": self._completed_count,
            "failed": self._failed_count,
            "pending": self._task_count - total if total <= self._task_count else 0,
            "success_rate": (self._completed_count / total * 100) if total > 0 else 0.0,
            "total_time": total_time,
            "is_running": self._is_running
        }
    
    def get_all_results(self) -> Dict[str, TaskResult]:
        with self._lock:
            return dict(self._results)


def _execute_with_retry(
    func: Callable,
    args: Tuple,
    kwargs: Dict,
    task_id: str,
    max_retries: int,
    retry_delay: float,
    timeout: Optional[float]
) -> TaskResult:
    start_time = datetime.now()
    retry_count = 0
    last_exception = None
    
    while retry_count <= max_retries:
        try:
            result = func(*args, **kwargs)
            end_time = datetime.now()
            execution_time = (end_time - start_time).total_seconds()
            
            return TaskResult(
                task_id=task_id,
                status=TaskStatus.SUCCESS,
                result=result,
                start_time=start_time,
                end_time=end_time,
                execution_time=execution_time,
                retry_count=retry_count
            )
            
        except Exception as e:
            last_exception = e
            retry_count += 1
            if retry_count <= max_retries:
                time.sleep(retry_delay)
    
    end_time = datetime.now()
    execution_time = (end_time - start_time).total_seconds()
    
    return TaskResult(
        task_id=task_id,
        status=TaskStatus.FAILED,
        exception=last_exception,
        start_time=start_time,
        end_time=end_time,
        execution_time=execution_time,
        retry_count=retry_count - 1,
        error_message=str(last_exception)
    )


class ThreadPoolExecutor(BaseExecutor):
    def __init__(self, config: ExecutorConfig):
        super().__init__(config)
        self._executor: Optional[concurrent.futures.ThreadPoolExecutor] = None
        self._futures: Dict[str, concurrent.futures.Future] = {}
        self._init_executor()
    
    def _init_executor(self) -> None:
        with self._lock:
            if self._executor is None:
                self._executor = concurrent.futures.ThreadPoolExecutor(
                    max_workers=self.config.max_workers
                )
                self._is_running = True
                self._start_time = datetime.now()
                self.logger.info(f"Thread pool initialized with {self.config.max_workers} workers")
    
    def submit(
        self,
        func: Callable[..., R],
        *args,
        task_id: Optional[str] = None,
        timeout: Optional[float] = None,
        max_retries: int = 0,
        on_success: Optional[Callable[[TaskResult[R]], None]] = None,
        on_failure: Optional[Callable[[TaskResult[R]], None]] = None,
        **kwargs
    ) -> str:
        self._init_executor()
        
        tid = task_id or self._generate_task_id()
        actual_max_retries = max_retries if max_retries > 0 else self.config.default_max_retries
        actual_timeout = timeout if timeout is not None else self.config.default_timeout
        
        with self._lock:
            self._task_count += 1
            if on_success:
                self._completed_callbacks[tid] = on_success
            if on_failure:
                self._failure_callbacks[tid] = on_failure
        
        future = self._executor.submit(
            _execute_with_retry,
            func,
            args,
            kwargs,
            tid,
            actual_max_retries,
            self.config.retry_delay,
            actual_timeout
        )
        
        with self._lock:
            self._futures[tid] = future
        
        future.add_done_callback(lambda f: self._future_done(tid, f))
        
        self.logger.info(f"Submitted task {tid} to thread pool")
        return tid
    
    def _future_done(self, task_id: str, future: concurrent.futures.Future) -> None:
        try:
            if future.cancelled():
                result = TaskResult(
                    task_id=task_id,
                    status=TaskStatus.CANCELLED,
                    error_message="Task was cancelled"
                )
            else:
                result = future.result(timeout=1.0)
        except concurrent.futures.TimeoutError:
            result = TaskResult(
                task_id=task_id,
                status=TaskStatus.TIMEOUT,
                error_message="Future result timeout"
            )
        except Exception as e:
            result = TaskResult(
                task_id=task_id,
                status=TaskStatus.FAILED,
                exception=e,
                error_message=str(e)
            )
        
        self._handle_result(result)
    
    def submit_batch(
        self,
        tasks: List[Tuple[Callable, Tuple, Dict]],
        timeout: Optional[float] = None,
        max_retries: int = 0
    ) -> List[str]:
        task_ids = []
        for func, args, kwargs in tasks:
            tid = self.submit(
                func, *args,
                timeout=timeout,
                max_retries=max_retries,
                **kwargs
            )
            task_ids.append(tid)
        return task_ids
    
    def get_result(self, task_id: str, timeout: Optional[float] = None) -> TaskResult:
        with self._lock:
            if task_id in self._results:
                return self._results[task_id]
            future = self._futures.get(task_id)
        
        if future is None:
            raise ValueError(f"Unknown task: {task_id}")
        
        try:
            future.result(timeout=timeout)
        except:
            pass
        
        with self._lock:
            return self._results.get(
                task_id,
                TaskResult(
                    task_id=task_id,
                    status=TaskStatus.TIMEOUT,
                    error_message="Task not completed yet"
                )
            )
    
    def wait_all(self, timeout: Optional[float] = None) -> Dict[str, TaskResult]:
        with self._lock:
            futures = list(self._futures.values())
        
        if futures:
            concurrent.futures.wait(futures, timeout=timeout)
        
        return self.get_all_results()
    
    def shutdown(self, wait: bool = True, force: bool = False) -> None:
        self._is_shutting_down = True
        
        if force:
            with self._lock:
                for task_id, future in self._futures.items():
                    if not future.done():
                        future.cancel()
                        self.logger.warning(f"Cancelled task {task_id}")
        
        if self._executor:
            self._executor.shutdown(wait=wait)
        
        self._is_running = False
        self.logger.info(f"Thread pool {self.config.name} shutdown complete")


def _process_wrapper(
    func: Callable,
    args: Tuple,
    kwargs: Dict,
    task_id: str,
    max_retries: int,
    retry_delay: float
) -> Tuple[str, TaskResult]:
    result = _execute_with_retry(
        func, args, kwargs, task_id, max_retries, retry_delay, None
    )
    return (task_id, result)


class ProcessPoolExecutor(BaseExecutor):
    def __init__(self, config: ExecutorConfig):
        super().__init__(config)
        self._executor: Optional[concurrent.futures.ProcessPoolExecutor] = None
        self._futures: Dict[str, concurrent.futures.Future] = {}
        self._init_executor()
    
    def _init_executor(self) -> None:
        with self._lock:
            if self._executor is None:
                self._executor = concurrent.futures.ProcessPoolExecutor(
                    max_workers=self.config.max_workers
                )
                self._is_running = True
                self._start_time = datetime.now()
                self.logger.info(f"Process pool initialized with {self.config.max_workers} workers")
    
    def submit(
        self,
        func: Callable[..., R],
        *args,
        task_id: Optional[str] = None,
        timeout: Optional[float] = None,
        max_retries: int = 0,
        on_success: Optional[Callable[[TaskResult[R]], None]] = None,
        on_failure: Optional[Callable[[TaskResult[R]], None]] = None,
        **kwargs
    ) -> str:
        self._init_executor()
        
        tid = task_id or self._generate_task_id()
        actual_max_retries = max_retries if max_retries > 0 else self.config.default_max_retries
        
        with self._lock:
            self._task_count += 1
            if on_success:
                self._completed_callbacks[tid] = on_success
            if on_failure:
                self._failure_callbacks[tid] = on_failure
        
        all_kwargs = {}
        all_kwargs.update(kwargs)
        
        future = self._executor.submit(
            _process_wrapper,
            func,
            args,
            all_kwargs,
            tid,
            actual_max_retries,
            self.config.retry_delay
        )
        
        with self._lock:
            self._futures[tid] = future
        
        future.add_done_callback(lambda f: self._future_done(tid, f))
        
        self.logger.info(f"Submitted task {tid} to process pool")
        return tid
    
    def _future_done(self, task_id: str, future: concurrent.futures.Future) -> None:
        try:
            if future.cancelled():
                result = TaskResult(
                    task_id=task_id,
                    status=TaskStatus.CANCELLED,
                    error_message="Task was cancelled"
                )
            else:
                _, result = future.result(timeout=1.0)
        except concurrent.futures.TimeoutError:
            result = TaskResult(
                task_id=task_id,
                status=TaskStatus.TIMEOUT,
                error_message="Future result timeout"
            )
        except Exception as e:
            result = TaskResult(
                task_id=task_id,
                status=TaskStatus.FAILED,
                exception=e,
                error_message=str(e)
            )
        
        self._handle_result(result)
    
    def submit_batch(
        self,
        tasks: List[Tuple[Callable, Tuple, Dict]],
        timeout: Optional[float] = None,
        max_retries: int = 0
    ) -> List[str]:
        task_ids = []
        for func, args, kwargs in tasks:
            tid = self.submit(
                func, *args,
                timeout=timeout,
                max_retries=max_retries,
                **kwargs
            )
            task_ids.append(tid)
        return task_ids
    
    def get_result(self, task_id: str, timeout: Optional[float] = None) -> TaskResult:
        with self._lock:
            if task_id in self._results:
                return self._results[task_id]
            future = self._futures.get(task_id)
        
        if future is None:
            raise ValueError(f"Unknown task: {task_id}")
        
        try:
            future.result(timeout=timeout)
        except:
            pass
        
        with self._lock:
            return self._results.get(
                task_id,
                TaskResult(
                    task_id=task_id,
                    status=TaskStatus.TIMEOUT,
                    error_message="Task not completed yet"
                )
            )
    
    def wait_all(self, timeout: Optional[float] = None) -> Dict[str, TaskResult]:
        with self._lock:
            futures = list(self._futures.values())
        
        if futures:
            concurrent.futures.wait(futures, timeout=timeout)
        
        return self.get_all_results()
    
    def shutdown(self, wait: bool = True, force: bool = False) -> None:
        self._is_shutting_down = True
        
        if force:
            with self._lock:
                for task_id, future in self._futures.items():
                    if not future.done():
                        future.cancel()
                        self.logger.warning(f"Cancelled task {task_id}")
        
        if self._executor:
            self._executor.shutdown(wait=wait)
        
        self._is_running = False
        self.logger.info(f"Process pool {self.config.name} shutdown complete")


async def _async_execute_with_retry(
    func: Callable,
    args: Tuple,
    kwargs: Dict,
    task_id: str,
    max_retries: int,
    retry_delay: float,
    timeout: Optional[float]
) -> TaskResult:
    start_time = datetime.now()
    retry_count = 0
    last_exception = None
    
    while retry_count <= max_retries:
        try:
            if asyncio.iscoroutinefunction(func):
                if timeout:
                    result = await asyncio.wait_for(
                        func(*args, **kwargs),
                        timeout=timeout
                    )
                else:
                    result = await func(*args, **kwargs)
            else:
                if timeout:
                    result = await asyncio.wait_for(
                        asyncio.to_thread(func, *args, **kwargs),
                        timeout=timeout
                    )
                else:
                    result = await asyncio.to_thread(func, *args, **kwargs)
            
            end_time = datetime.now()
            execution_time = (end_time - start_time).total_seconds()
            
            return TaskResult(
                task_id=task_id,
                status=TaskStatus.SUCCESS,
                result=result,
                start_time=start_time,
                end_time=end_time,
                execution_time=execution_time,
                retry_count=retry_count
            )
            
        except asyncio.TimeoutError:
            last_exception = TimeoutError("Task timeout")
            retry_count += 1
            if retry_count <= max_retries:
                await asyncio.sleep(retry_delay)
        except Exception as e:
            last_exception = e
            retry_count += 1
            if retry_count <= max_retries:
                await asyncio.sleep(retry_delay)
    
    end_time = datetime.now()
    execution_time = (end_time - start_time).total_seconds()
    
    return TaskResult(
        task_id=task_id,
        status=TaskStatus.FAILED,
        exception=last_exception,
        start_time=start_time,
        end_time=end_time,
        execution_time=execution_time,
        retry_count=retry_count - 1,
        error_message=str(last_exception)
    )


class AsyncPoolExecutor(BaseExecutor):
    def __init__(self, config: ExecutorConfig):
        super().__init__(config)
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._loop_thread: Optional[threading.Thread] = None
        self._async_tasks: Dict[str, asyncio.Task] = {}
        self._semaphore: Optional[asyncio.Semaphore] = None
        self._init_loop()
    
    def _init_loop(self) -> None:
        with self._lock:
            if self._loop is None:
                self._loop = asyncio.new_event_loop()
                self._semaphore = asyncio.Semaphore(self.config.max_workers)
                self._is_running = True
                self._start_time = datetime.now()
                
                def run_loop():
                    asyncio.set_event_loop(self._loop)
                    self._loop.run_forever()
                
                self._loop_thread = threading.Thread(target=run_loop, daemon=True)
                self._loop_thread.start()
                
                self.logger.info(f"Async pool initialized with {self.config.max_workers} concurrent tasks")
    
    def submit(
        self,
        func: Callable[..., R],
        *args,
        task_id: Optional[str] = None,
        timeout: Optional[float] = None,
        max_retries: int = 0,
        on_success: Optional[Callable[[TaskResult[R]], None]] = None,
        on_failure: Optional[Callable[[TaskResult[R]], None]] = None,
        **kwargs
    ) -> str:
        self._init_loop()
        
        tid = task_id or self._generate_task_id()
        actual_max_retries = max_retries if max_retries > 0 else self.config.default_max_retries
        actual_timeout = timeout if timeout is not None else self.config.default_timeout
        
        with self._lock:
            self._task_count += 1
            if on_success:
                self._completed_callbacks[tid] = on_success
            if on_failure:
                self._failure_callbacks[tid] = on_failure
        
        async def run_task() -> TaskResult:
            async with self._semaphore:
                return await _async_execute_with_retry(
                    func, args, kwargs, tid,
                    actual_max_retries, self.config.retry_delay, actual_timeout
                )
        
        async def task_wrapper() -> None:
            try:
                result = await run_task()
                self._handle_result(result)
            except Exception as e:
                result = TaskResult(
                    task_id=tid,
                    status=TaskStatus.FAILED,
                    exception=e,
                    error_message=str(e)
                )
                self._handle_result(result)
        
        asyncio.run_coroutine_threadsafe(task_wrapper(), self._loop)
        
        self.logger.info(f"Submitted task {tid} to async pool")
        return tid
    
    def submit_batch(
        self,
        tasks: List[Tuple[Callable, Tuple, Dict]],
        timeout: Optional[float] = None,
        max_retries: int = 0
    ) -> List[str]:
        task_ids = []
        for func, args, kwargs in tasks:
            tid = self.submit(
                func, *args,
                timeout=timeout,
                max_retries=max_retries,
                **kwargs
            )
            task_ids.append(tid)
        return task_ids
    
    def get_result(self, task_id: str, timeout: Optional[float] = None) -> TaskResult:
        import time as t
        
        start = t.time()
        while timeout is None or t.time() - start < timeout:
            with self._lock:
                if task_id in self._results:
                    return self._results[task_id]
            t.sleep(0.1)
        
        return TaskResult(
            task_id=task_id,
            status=TaskStatus.TIMEOUT,
            error_message="Task not completed yet"
        )
    
    def wait_all(self, timeout: Optional[float] = None) -> Dict[str, TaskResult]:
        import time as t
        
        start = t.time()
        while timeout is None or t.time() - start < timeout:
            with self._lock:
                if len(self._results) >= self._task_count:
                    break
            t.sleep(0.1)
        
        return self.get_all_results()
    
    def shutdown(self, wait: bool = True, force: bool = False) -> None:
        self._is_shutting_down = True
        
        if self._loop and self._loop.is_running():
            self._loop.call_soon_threadsafe(self._loop.stop)
        
        self._is_running = False
        self.logger.info(f"Async pool {self.config.name} shutdown complete")


class ConcurrentExecutor:
    def __init__(
        self,
        thread_config: Optional[ExecutorConfig] = None,
        process_config: Optional[ExecutorConfig] = None,
        async_config: Optional[ExecutorConfig] = None
    ):
        self._thread_config = thread_config or ExecutorConfig(
            max_workers=10,
            name="thread_pool"
        )
        self._process_config = process_config or ExecutorConfig(
            max_workers=4,
            name="process_pool"
        )
        self._async_config = async_config or ExecutorConfig(
            max_workers=100,
            name="async_pool"
        )
        
        self._thread_executor: Optional[ThreadPoolExecutor] = None
        self._process_executor: Optional[ProcessPoolExecutor] = None
        self._async_executor: Optional[AsyncPoolExecutor] = None
        
        self.logger = logging.getLogger("ConcurrentExecutor")
    
    @property
    def thread_pool(self) -> ThreadPoolExecutor:
        if self._thread_executor is None:
            self._thread_executor = ThreadPoolExecutor(self._thread_config)
        return self._thread_executor
    
    @property
    def process_pool(self) -> ProcessPoolExecutor:
        if self._process_executor is None:
            self._process_executor = ProcessPoolExecutor(self._process_config)
        return self._process_executor
    
    @property
    def async_pool(self) -> AsyncPoolExecutor:
        if self._async_executor is None:
            self._async_executor = AsyncPoolExecutor(self._async_config)
        return self._async_executor
    
    def submit_thread(
        self,
        func: Callable[..., R],
        *args,
        **kwargs
    ) -> str:
        return self.thread_pool.submit(func, *args, **kwargs)
    
    def submit_process(
        self,
        func: Callable[..., R],
        *args,
        **kwargs
    ) -> str:
        return self.process_pool.submit(func, *args, **kwargs)
    
    def submit_async(
        self,
        func: Callable[..., R],
        *args,
        **kwargs
    ) -> str:
        return self.async_pool.submit(func, *args, **kwargs)
    
    def shutdown_all(self, wait: bool = True, force: bool = False) -> None:
        if self._thread_executor:
            self._thread_executor.shutdown(wait=wait, force=force)
        if self._process_executor:
            self._process_executor.shutdown(wait=wait, force=force)
        if self._async_executor:
            self._async_executor.shutdown(wait=wait, force=force)
    
    def get_stats(self) -> Dict[str, Dict]:
        stats = {}
        if self._thread_executor:
            stats["thread_pool"] = self._thread_executor.get_stats()
        if self._process_executor:
            stats["process_pool"] = self._process_executor.get_stats()
        if self._async_executor:
            stats["async_pool"] = self._async_executor.get_stats()
        return stats
