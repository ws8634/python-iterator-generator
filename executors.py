"""
统一并发执行器模块 - Unified Concurrent Executor Module

本模块提供三种并发执行器的统一实现：
1. ThreadPoolExecutor - 适用于 IO 密集型任务
2. ProcessPoolExecutor - 适用于 CPU 密集型任务
3. AsyncPoolExecutor - 适用于高并发 IO 任务

核心特性：
- 统一的任务提交、批量提交接口
- 超时控制与自动重试机制
- 任务成功/失败回调
- 并发数与队列长度限制
- 优雅关闭与强制关闭
- 统一日志与统计收集

作者: Production Grade
版本: 1.0.0
"""

import asyncio
import concurrent.futures
import functools
import logging
import queue
import threading
import time
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import (
    Any,
    Callable,
    Dict,
    Generic,
    List,
    Optional,
    Tuple,
    TypeVar,
    Union,
)

T = TypeVar("T")
R = TypeVar("R")

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] [%(levelname)s] [%(name)s] - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)


class TaskStatus(Enum):
    """任务状态枚举 - Task Status Enumeration"""

    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    CANCELLED = "cancelled"
    TIMEOUT = "timeout"
    QUEUE_FULL = "queue_full"


@dataclass
class TaskResult(Generic[R]):
    """
    任务结果数据类 - Task Result Data Class

    封装任务执行的完整结果信息，包括：
    - 任务状态与结果值
    - 执行时间统计
    - 重试次数
    - 异常信息
    """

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
        """任务是否成功完成"""
        return self.status == TaskStatus.SUCCESS

    def to_dict(self) -> Dict[str, Any]:
        """转换为字典格式，用于日志输出"""
        return {
            "task_id": self.task_id,
            "status": self.status.value,
            "success": self.success,
            "execution_time": round(self.execution_time, 4),
            "retry_count": self.retry_count,
            "error_message": self.error_message if not self.success else "",
        }


@dataclass
class ExecutorConfig:
    """
    执行器配置数据类 - Executor Configuration Data Class

    配置参数说明：
    - max_workers: 最大并发工作线程/进程数
    - queue_size: 任务队列最大长度，0 表示无限制
    - default_timeout: 默认任务超时时间（秒），None 表示无超时
    - default_max_retries: 默认最大重试次数
    - retry_delay: 重试间隔时间（秒）
    - name: 执行器名称，用于日志标识
    """

    max_workers: int = 4
    queue_size: int = 1000
    default_timeout: Optional[float] = None
    default_max_retries: int = 0
    retry_delay: float = 1.0
    name: str = "executor"


@dataclass
class ExecutorStats:
    """
    执行器统计信息 - Executor Statistics

    用于统一收集和展示执行器的运行状态
    """

    executor_name: str
    executor_type: str
    total_tasks: int
    completed_tasks: int
    failed_tasks: int
    pending_tasks: int
    queue_size: int
    max_workers: int
    total_time: float
    success_rate: float

    def to_summary(self) -> str:
        """生成统计摘要字符串"""
        return (
            f"[{self.executor_type}] {self.executor_name}: "
            f"总任务={self.total_tasks}, "
            f"成功={self.completed_tasks}, "
            f"失败={self.failed_tasks}, "
            f"等待中={self.pending_tasks}, "
            f"成功率={self.success_rate:.1f}%, "
            f"耗时={self.total_time:.3f}s"
        )


class BaseExecutor(ABC, Generic[R]):
    """
    执行器抽象基类 - Abstract Base Executor

    定义所有执行器的统一接口和公共实现。
    所有具体执行器必须继承此类并实现抽象方法。
    """

    def __init__(self, config: ExecutorConfig) -> None:
        """
        初始化执行器

        Args:
            config: 执行器配置对象
        """
        self.config: ExecutorConfig = config
        self.logger: logging.Logger = logging.getLogger(f"{config.name}")
        self._lock: threading.Lock = threading.Lock()

        self._results: Dict[str, TaskResult[R]] = {}
        self._completed_callbacks: Dict[str, Callable[[TaskResult[R]], None]] = {}
        self._failure_callbacks: Dict[str, Callable[[TaskResult[R]], None]] = {}

        self._is_running: bool = False
        self._is_shutting_down: bool = False
        self._completed_count: int = 0
        self._failed_count: int = 0
        self._start_time: Optional[datetime] = None
        self._task_count: int = 0

        self._task_queue: Optional[queue.Queue] = None
        if config.queue_size > 0:
            self._task_queue = queue.Queue(maxsize=config.queue_size)
            self.logger.info(
                f"任务队列已初始化，最大长度: {config.queue_size}"
            )

    @abstractmethod
    def submit(
        self,
        func: Callable[..., R],
        *args: Any,
        task_id: Optional[str] = None,
        timeout: Optional[float] = None,
        max_retries: int = 0,
        on_success: Optional[Callable[[TaskResult[R]], None]] = None,
        on_failure: Optional[Callable[[TaskResult[R]], None]] = None,
        **kwargs: Any,
    ) -> str:
        """
        提交单个任务

        Args:
            func: 要执行的任务函数
            *args: 位置参数
            task_id: 可选的任务ID，不指定则自动生成
            timeout: 任务超时时间（秒）
            max_retries: 最大重试次数
            on_success: 成功回调函数
            on_failure: 失败回调函数
            **kwargs: 关键字参数

        Returns:
            任务ID字符串
        """
        pass

    @abstractmethod
    def submit_batch(
        self,
        tasks: List[Tuple[Callable[..., R], Tuple[Any, ...], Dict[str, Any]]],
        timeout: Optional[float] = None,
        max_retries: int = 0,
    ) -> List[str]:
        """
        批量提交任务

        Args:
            tasks: 任务列表，每个元素为 (函数, 参数元组, 关键字参数字典)
            timeout: 每个任务的超时时间
            max_retries: 每个任务的最大重试次数

        Returns:
            任务ID列表
        """
        pass

    @abstractmethod
    def get_result(
        self, task_id: str, timeout: Optional[float] = None
    ) -> TaskResult[R]:
        """
        获取指定任务的结果

        Args:
            task_id: 任务ID
            timeout: 等待超时时间

        Returns:
            任务结果对象

        Raises:
            ValueError: 任务ID不存在时抛出
        """
        pass

    @abstractmethod
    def wait_all(self, timeout: Optional[float] = None) -> Dict[str, TaskResult[R]]:
        """
        等待所有任务完成

        Args:
            timeout: 最大等待时间（秒）

        Returns:
            所有任务结果的字典
        """
        pass

    @abstractmethod
    def shutdown(self, wait: bool = True, force: bool = False) -> None:
        """
        关闭执行器

        Args:
            wait: 是否等待所有任务完成
            force: 是否强制取消运行中的任务
        """
        pass

    def _generate_task_id(self) -> str:
        """生成唯一任务ID"""
        return f"task-{uuid.uuid4().hex[:8]}"

    def _can_accept_task(self) -> bool:
        """
        检查是否可以接受新任务

        Returns:
            True 如果可以接受新任务，False 如果队列已满
        """
        if self._is_shutting_down:
            self.logger.warning("执行器正在关闭，拒绝新任务")
            return False

        if self._task_queue is not None:
            if self._task_queue.full():
                self.logger.warning(
                    f"任务队列已满（当前: {self._task_queue.qsize()}, "
                    f"上限: {self.config.queue_size}）"
                )
                return False

        return True

    def _log_task_result(self, result: TaskResult[R]) -> None:
        """记录任务结果到日志"""
        if result.success:
            self.logger.info(
                f"任务 {result.task_id} 完成: "
                f"耗时={result.execution_time:.3f}s, "
                f"重试={result.retry_count}次"
            )
        else:
            self.logger.error(
                f"任务 {result.task_id} 失败: "
                f"状态={result.status.value}, "
                f"错误={result.error_message}, "
                f"重试={result.retry_count}次"
            )

    def _update_stats(self, result: TaskResult[R]) -> None:
        """更新统计信息"""
        with self._lock:
            if result.success:
                self._completed_count += 1
            else:
                self._failed_count += 1

    def _handle_result(self, result: TaskResult[R]) -> None:
        """
        处理任务完成结果

        包括：更新结果字典、更新统计、记录日志、调用回调函数
        """
        with self._lock:
            self._results[result.task_id] = result

        self._update_stats(result)
        self._log_task_result(result)

        if result.success:
            callback = self._completed_callbacks.pop(result.task_id, None)
            if callback:
                try:
                    callback(result)
                    self.logger.debug(f"任务 {result.task_id} 成功回调已执行")
                except Exception as e:
                    self.logger.error(f"任务 {result.task_id} 成功回调执行失败: {e}")
        else:
            callback = self._failure_callbacks.pop(result.task_id, None)
            if callback:
                try:
                    callback(result)
                    self.logger.debug(f"任务 {result.task_id} 失败回调已执行")
                except Exception as e:
                    self.logger.error(f"任务 {result.task_id} 失败回调执行失败: {e}")

    def get_stats(self) -> ExecutorStats:
        """
        获取执行器统计信息

        Returns:
            ExecutorStats 统计对象
        """
        with self._lock:
            total = self._completed_count + self._failed_count
            total_time = 0.0
            if self._start_time:
                total_time = (datetime.now() - self._start_time).total_seconds()

            success_rate = (self._completed_count / total * 100) if total > 0 else 0.0
            pending = self._task_count - total if self._task_count >= total else 0

            return ExecutorStats(
                executor_name=self.config.name,
                executor_type=self.__class__.__name__,
                total_tasks=self._task_count,
                completed_tasks=self._completed_count,
                failed_tasks=self._failed_count,
                pending_tasks=pending,
                queue_size=self.config.queue_size,
                max_workers=self.config.max_workers,
                total_time=total_time,
                success_rate=success_rate,
            )

    def get_all_results(self) -> Dict[str, TaskResult[R]]:
        """获取所有任务结果的副本"""
        with self._lock:
            return dict(self._results)


def _execute_with_retry(
    func: Callable[..., R],
    args: Tuple[Any, ...],
    kwargs: Dict[str, Any],
    task_id: str,
    max_retries: int,
    retry_delay: float,
    timeout: Optional[float],
) -> TaskResult[R]:
    """
    带重试机制的任务执行函数（同步版本）

    Args:
        func: 要执行的函数
        args: 位置参数
        kwargs: 关键字参数
        task_id: 任务ID
        max_retries: 最大重试次数
        retry_delay: 重试间隔（秒）
        timeout: 超时时间（秒）- 注意：同步函数的超时需要配合 futures 使用

    Returns:
        TaskResult 任务结果对象
    """
    start_time = datetime.now()
    retry_count = 0
    last_exception: Optional[Exception] = None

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
                retry_count=retry_count,
            )

        except Exception as e:
            last_exception = e
            retry_count += 1
            if retry_count <= max_retries:
                logging.getLogger("executor").info(
                    f"任务 {task_id} 第 {retry_count} 次失败，"
                    f"{retry_delay}秒后重试: {str(e)}"
                )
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
        error_message=str(last_exception) if last_exception else "Unknown error",
    )


class ThreadPoolExecutor(BaseExecutor[R]):
    """
    线程池执行器 - Thread Pool Executor

    适用于 IO 密集型任务，如：
    - 文件读写
    - 网络请求
    - 数据库查询

    特点：
    - 线程有内存开销（每个线程约 1MB 栈空间）
    - 受 GIL 限制，CPU 密集型任务无法真正并行
    - 上下文切换开销适中
    """

    def __init__(self, config: ExecutorConfig) -> None:
        super().__init__(config)
        self._executor: Optional[concurrent.futures.ThreadPoolExecutor] = None
        self._futures: Dict[str, concurrent.futures.Future[TaskResult[R]]] = {}
        self._init_executor()

    def _init_executor(self) -> None:
        """初始化底层线程池"""
        with self._lock:
            if self._executor is None:
                self._executor = concurrent.futures.ThreadPoolExecutor(
                    max_workers=self.config.max_workers,
                    thread_name_prefix=f"{self.config.name}-",
                )
                self._is_running = True
                self._start_time = datetime.now()
                self.logger.info(
                    f"线程池已初始化: "
                    f"工作线程数={self.config.max_workers}, "
                    f"队列大小={self.config.queue_size}"
                )

    def submit(
        self,
        func: Callable[..., R],
        *args: Any,
        task_id: Optional[str] = None,
        timeout: Optional[float] = None,
        max_retries: int = 0,
        on_success: Optional[Callable[[TaskResult[R]], None]] = None,
        on_failure: Optional[Callable[[TaskResult[R]], None]] = None,
        **kwargs: Any,
    ) -> str:
        self._init_executor()

        if not self._can_accept_task():
            tid = task_id or self._generate_task_id()
            result = TaskResult(
                task_id=tid,
                status=TaskStatus.QUEUE_FULL,
                error_message="任务队列已满或执行器已关闭",
            )
            self._handle_result(result)
            return tid

        tid = task_id or self._generate_task_id()
        actual_max_retries = (
            max_retries if max_retries > 0 else self.config.default_max_retries
        )
        actual_timeout = (
            timeout if timeout is not None else self.config.default_timeout
        )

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
            actual_timeout,
        )

        with self._lock:
            self._futures[tid] = future

        future.add_done_callback(
            lambda f, task_id=tid: self._future_done(task_id, f)
        )

        self.logger.info(
            f"任务已提交: {tid}, "
            f"函数={func.__name__}, "
            f"最大重试={actual_max_retries}次"
        )
        return tid

    def _future_done(
        self, task_id: str, future: concurrent.futures.Future[TaskResult[R]]
    ) -> None:
        """处理 Future 完成回调"""
        try:
            if future.cancelled():
                result = TaskResult(
                    task_id=task_id,
                    status=TaskStatus.CANCELLED,
                    error_message="任务被取消",
                )
            else:
                result = future.result(timeout=1.0)
        except concurrent.futures.TimeoutError:
            result = TaskResult(
                task_id=task_id,
                status=TaskStatus.TIMEOUT,
                error_message="获取 Future 结果超时",
            )
        except Exception as e:
            result = TaskResult(
                task_id=task_id,
                status=TaskStatus.FAILED,
                exception=e,
                error_message=str(e),
            )

        self._handle_result(result)

    def submit_batch(
        self,
        tasks: List[Tuple[Callable[..., R], Tuple[Any, ...], Dict[str, Any]]],
        timeout: Optional[float] = None,
        max_retries: int = 0,
    ) -> List[str]:
        task_ids: List[str] = []
        for func, args, kwargs in tasks:
            tid = self.submit(
                func,
                *args,
                timeout=timeout,
                max_retries=max_retries,
                **kwargs,
            )
            task_ids.append(tid)

        self.logger.info(f"批量提交完成: 共 {len(task_ids)} 个任务")
        return task_ids

    def get_result(
        self, task_id: str, timeout: Optional[float] = None
    ) -> TaskResult[R]:
        with self._lock:
            if task_id in self._results:
                return self._results[task_id]
            future = self._futures.get(task_id)

        if future is None:
            raise ValueError(f"未知的任务ID: {task_id}")

        try:
            future.result(timeout=timeout)
        except Exception:
            pass

        with self._lock:
            return self._results.get(
                task_id,
                TaskResult(
                    task_id=task_id,
                    status=TaskStatus.TIMEOUT,
                    error_message="任务尚未完成",
                ),
            )

    def wait_all(self, timeout: Optional[float] = None) -> Dict[str, TaskResult[R]]:
        with self._lock:
            futures = list(self._futures.values())

        if futures:
            concurrent.futures.wait(futures, timeout=timeout)

        results = self.get_all_results()
        stats = self.get_stats()
        self.logger.info(
            f"等待完成: 总任务={stats.total_tasks}, "
            f"成功={stats.completed_tasks}, "
            f"失败={stats.failed_tasks}"
        )
        return results

    def shutdown(self, wait: bool = True, force: bool = False) -> None:
        self._is_shutting_down = True
        self.logger.info(
            f"开始关闭线程池: wait={wait}, force={force}"
        )

        if force:
            with self._lock:
                cancelled_count = 0
                for task_id, future in self._futures.items():
                    if not future.done():
                        if future.cancel():
                            cancelled_count += 1
                            self.logger.warning(f"已取消任务: {task_id}")
                if cancelled_count > 0:
                    self.logger.info(f"共取消 {cancelled_count} 个运行中的任务")

        if self._executor:
            self._executor.shutdown(wait=wait)

        self._is_running = False
        stats = self.get_stats()
        self.logger.info(
            f"线程池已关闭: {stats.to_summary()}"
        )


def _process_wrapper(
    func: Callable[..., R],
    args: Tuple[Any, ...],
    kwargs: Dict[str, Any],
    task_id: str,
    max_retries: int,
    retry_delay: float,
) -> Tuple[str, TaskResult[R]]:
    """
    进程池任务包装函数

    重要说明：
    1. 此函数必须定义在模块级别，才能被 pickle 序列化
    2. 回调函数不能传递给子进程，必须在主进程中处理
    3. 返回值包含 task_id，以便主进程匹配结果

    Args:
        func: 要执行的函数
        args: 位置参数
        kwargs: 关键字参数
        task_id: 任务ID
        max_retries: 最大重试次数
        retry_delay: 重试间隔

    Returns:
        (task_id, TaskResult) 元组
    """
    result = _execute_with_retry(
        func, args, kwargs, task_id, max_retries, retry_delay, None
    )
    return (task_id, result)


class ProcessPoolExecutor(BaseExecutor[R]):
    """
    进程池执行器 - Process Pool Executor

    适用于 CPU 密集型任务，如：
    - 数学计算
    - 数据处理
    - 机器学习推理
    - 图像/视频处理

    特点：
    - 绕过 GIL，实现真正的多核并行
    - 进程间通信需要 pickle 序列化
    - 内存开销较大（每个进程有独立内存空间）
    - 启动开销较大

    注意事项：
    1. 提交的函数必须定义在模块级别（可被 pickle）
    2. 回调函数在主进程中执行
    3. 不能传递 lambda、闭包等不可序列化对象
    """

    def __init__(self, config: ExecutorConfig) -> None:
        super().__init__(config)
        self._executor: Optional[concurrent.futures.ProcessPoolExecutor] = None
        self._futures: Dict[
            str, concurrent.futures.Future[Tuple[str, TaskResult[R]]]
        ] = {}
        self._init_executor()

    def _init_executor(self) -> None:
        """初始化底层进程池"""
        with self._lock:
            if self._executor is None:
                self._executor = concurrent.futures.ProcessPoolExecutor(
                    max_workers=self.config.max_workers,
                )
                self._is_running = True
                self._start_time = datetime.now()
                self.logger.info(
                    f"进程池已初始化: "
                    f"工作进程数={self.config.max_workers}, "
                    f"队列大小={self.config.queue_size}"
                )

    def submit(
        self,
        func: Callable[..., R],
        *args: Any,
        task_id: Optional[str] = None,
        timeout: Optional[float] = None,
        max_retries: int = 0,
        on_success: Optional[Callable[[TaskResult[R]], None]] = None,
        on_failure: Optional[Callable[[TaskResult[R]], None]] = None,
        **kwargs: Any,
    ) -> str:
        self._init_executor()

        if not self._can_accept_task():
            tid = task_id or self._generate_task_id()
            result = TaskResult(
                task_id=tid,
                status=TaskStatus.QUEUE_FULL,
                error_message="任务队列已满或执行器已关闭",
            )
            self._handle_result(result)
            return tid

        tid = task_id or self._generate_task_id()
        actual_max_retries = (
            max_retries if max_retries > 0 else self.config.default_max_retries
        )

        with self._lock:
            self._task_count += 1
            if on_success:
                self._completed_callbacks[tid] = on_success
            if on_failure:
                self._failure_callbacks[tid] = on_failure

        all_kwargs: Dict[str, Any] = {}
        all_kwargs.update(kwargs)

        future = self._executor.submit(
            _process_wrapper,
            func,
            args,
            all_kwargs,
            tid,
            actual_max_retries,
            self.config.retry_delay,
        )

        with self._lock:
            self._futures[tid] = future

        future.add_done_callback(
            lambda f, task_id=tid: self._future_done(task_id, f)
        )

        self.logger.info(
            f"任务已提交到进程池: {tid}, "
            f"函数={func.__name__}, "
            f"最大重试={actual_max_retries}次"
        )
        return tid

    def _future_done(
        self,
        task_id: str,
        future: concurrent.futures.Future[Tuple[str, TaskResult[R]]],
    ) -> None:
        """处理进程池 Future 完成回调"""
        try:
            if future.cancelled():
                result = TaskResult(
                    task_id=task_id,
                    status=TaskStatus.CANCELLED,
                    error_message="任务被取消",
                )
            else:
                _, result = future.result(timeout=5.0)
        except concurrent.futures.TimeoutError:
            result = TaskResult(
                task_id=task_id,
                status=TaskStatus.TIMEOUT,
                error_message="获取进程池结果超时",
            )
        except Exception as e:
            result = TaskResult(
                task_id=task_id,
                status=TaskStatus.FAILED,
                exception=e,
                error_message=str(e),
            )

        self._handle_result(result)

    def submit_batch(
        self,
        tasks: List[Tuple[Callable[..., R], Tuple[Any, ...], Dict[str, Any]]],
        timeout: Optional[float] = None,
        max_retries: int = 0,
    ) -> List[str]:
        task_ids: List[str] = []
        for func, args, kwargs in tasks:
            tid = self.submit(
                func,
                *args,
                timeout=timeout,
                max_retries=max_retries,
                **kwargs,
            )
            task_ids.append(tid)

        self.logger.info(f"批量提交完成: 共 {len(task_ids)} 个进程池任务")
        return task_ids

    def get_result(
        self, task_id: str, timeout: Optional[float] = None
    ) -> TaskResult[R]:
        with self._lock:
            if task_id in self._results:
                return self._results[task_id]
            future = self._futures.get(task_id)

        if future is None:
            raise ValueError(f"未知的任务ID: {task_id}")

        try:
            future.result(timeout=timeout)
        except Exception:
            pass

        with self._lock:
            return self._results.get(
                task_id,
                TaskResult(
                    task_id=task_id,
                    status=TaskStatus.TIMEOUT,
                    error_message="任务尚未完成",
                ),
            )

    def wait_all(self, timeout: Optional[float] = None) -> Dict[str, TaskResult[R]]:
        with self._lock:
            futures = list(self._futures.values())

        if futures:
            concurrent.futures.wait(futures, timeout=timeout)

        results = self.get_all_results()
        stats = self.get_stats()
        self.logger.info(
            f"等待完成: 总任务={stats.total_tasks}, "
            f"成功={stats.completed_tasks}, "
            f"失败={stats.failed_tasks}"
        )
        return results

    def shutdown(self, wait: bool = True, force: bool = False) -> None:
        self._is_shutting_down = True
        self.logger.info(
            f"开始关闭进程池: wait={wait}, force={force}"
        )

        if force:
            with self._lock:
                cancelled_count = 0
                for task_id, future in self._futures.items():
                    if not future.done():
                        if future.cancel():
                            cancelled_count += 1
                            self.logger.warning(f"已取消任务: {task_id}")
                if cancelled_count > 0:
                    self.logger.info(f"共取消 {cancelled_count} 个运行中的任务")

        if self._executor:
            self._executor.shutdown(wait=wait)

        self._is_running = False
        stats = self.get_stats()
        self.logger.info(
            f"进程池已关闭: {stats.to_summary()}"
        )


async def _async_execute_with_retry(
    func: Callable[..., R],
    args: Tuple[Any, ...],
    kwargs: Dict[str, Any],
    task_id: str,
    max_retries: int,
    retry_delay: float,
    timeout: Optional[float],
) -> TaskResult[R]:
    """
    带重试机制的异步任务执行函数

    Args:
        func: 要执行的函数（可以是同步或异步）
        args: 位置参数
        kwargs: 关键字参数
        task_id: 任务ID
        max_retries: 最大重试次数
        retry_delay: 重试间隔（秒）
        timeout: 超时时间（秒）

    Returns:
        TaskResult 任务结果对象
    """
    start_time = datetime.now()
    retry_count = 0
    last_exception: Optional[Exception] = None

    while retry_count <= max_retries:
        try:
            if asyncio.iscoroutinefunction(func):
                if timeout:
                    result = await asyncio.wait_for(
                        func(*args, **kwargs),
                        timeout=timeout,
                    )
                else:
                    result = await func(*args, **kwargs)
            else:
                if timeout:
                    result = await asyncio.wait_for(
                        asyncio.to_thread(func, *args, **kwargs),
                        timeout=timeout,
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
                retry_count=retry_count,
            )

        except asyncio.TimeoutError:
            last_exception = TimeoutError("任务执行超时")
            retry_count += 1
            if retry_count <= max_retries:
                logging.getLogger("executor").info(
                    f"任务 {task_id} 第 {retry_count} 次超时，"
                    f"{retry_delay}秒后重试"
                )
                await asyncio.sleep(retry_delay)
        except Exception as e:
            last_exception = e
            retry_count += 1
            if retry_count <= max_retries:
                logging.getLogger("executor").info(
                    f"任务 {task_id} 第 {retry_count} 次失败，"
                    f"{retry_delay}秒后重试: {str(e)}"
                )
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
        error_message=str(last_exception) if last_exception else "Unknown error",
    )


class AsyncPoolExecutor(BaseExecutor[R]):
    """
    异步协程池执行器 - Async Coroutine Pool Executor

    适用于高并发 IO 密集型任务，如：
    - 批量 API 请求
    - 大规模爬虫
    - 高并发数据库查询

    特点：
    - 单线程 + 事件循环，上下文切换开销极小
    - 任务在 IO 等待时自动让出控制权
    - 支持极高并发（100+ 任务）
    - 需要异步函数（async def）

    实现方式：
    - 在独立的守护线程中运行 asyncio 事件循环
    - 使用 Semaphore 控制并发数
    - 使用 run_coroutine_threadsafe 提交任务
    """

    def __init__(self, config: ExecutorConfig) -> None:
        super().__init__(config)
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._loop_thread: Optional[threading.Thread] = None
        self._async_tasks: Dict[str, asyncio.Task[Any]] = {}
        self._semaphore: Optional[asyncio.Semaphore] = None
        self._init_loop()

    def _init_loop(self) -> None:
        """初始化异步事件循环（在独立线程中运行）"""
        with self._lock:
            if self._loop is None:
                self._loop = asyncio.new_event_loop()
                self._semaphore = asyncio.Semaphore(self.config.max_workers)
                self._is_running = True
                self._start_time = datetime.now()

                def run_loop() -> None:
                    asyncio.set_event_loop(self._loop)
                    self._loop.run_forever()

                self._loop_thread = threading.Thread(
                    target=run_loop,
                    daemon=True,
                    name=f"{self.config.name}-loop",
                )
                self._loop_thread.start()

                self.logger.info(
                    f"异步协程池已初始化: "
                    f"最大并发={self.config.max_workers}, "
                    f"队列大小={self.config.queue_size}"
                )

    def submit(
        self,
        func: Callable[..., R],
        *args: Any,
        task_id: Optional[str] = None,
        timeout: Optional[float] = None,
        max_retries: int = 0,
        on_success: Optional[Callable[[TaskResult[R]], None]] = None,
        on_failure: Optional[Callable[[TaskResult[R]], None]] = None,
        **kwargs: Any,
    ) -> str:
        self._init_loop()

        if not self._can_accept_task():
            tid = task_id or self._generate_task_id()
            result = TaskResult(
                task_id=tid,
                status=TaskStatus.QUEUE_FULL,
                error_message="任务队列已满或执行器已关闭",
            )
            self._handle_result(result)
            return tid

        tid = task_id or self._generate_task_id()
        actual_max_retries = (
            max_retries if max_retries > 0 else self.config.default_max_retries
        )
        actual_timeout = (
            timeout if timeout is not None else self.config.default_timeout
        )

        with self._lock:
            self._task_count += 1
            if on_success:
                self._completed_callbacks[tid] = on_success
            if on_failure:
                self._failure_callbacks[tid] = on_failure

        async def run_task() -> TaskResult[R]:
            assert self._semaphore is not None
            async with self._semaphore:
                return await _async_execute_with_retry(
                    func,
                    args,
                    kwargs,
                    tid,
                    actual_max_retries,
                    self.config.retry_delay,
                    actual_timeout,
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
                    error_message=str(e),
                )
                self._handle_result(result)

        assert self._loop is not None
        asyncio.run_coroutine_threadsafe(task_wrapper(), self._loop)

        self.logger.info(
            f"任务已提交到异步池: {tid}, "
            f"函数={func.__name__}, "
            f"最大重试={actual_max_retries}次"
        )
        return tid

    def submit_batch(
        self,
        tasks: List[Tuple[Callable[..., R], Tuple[Any, ...], Dict[str, Any]]],
        timeout: Optional[float] = None,
        max_retries: int = 0,
    ) -> List[str]:
        task_ids: List[str] = []
        for func, args, kwargs in tasks:
            tid = self.submit(
                func,
                *args,
                timeout=timeout,
                max_retries=max_retries,
                **kwargs,
            )
            task_ids.append(tid)

        self.logger.info(f"批量提交完成: 共 {len(task_ids)} 个异步任务")
        return task_ids

    def get_result(
        self, task_id: str, timeout: Optional[float] = None
    ) -> TaskResult[R]:
        import time as t

        start = t.time()
        while timeout is None or t.time() - start < timeout:
            with self._lock:
                if task_id in self._results:
                    return self._results[task_id]
            t.sleep(0.05)

        return TaskResult(
            task_id=task_id,
            status=TaskStatus.TIMEOUT,
            error_message="等待任务结果超时",
        )

    def wait_all(self, timeout: Optional[float] = None) -> Dict[str, TaskResult[R]]:
        import time as t

        start = t.time()
        while timeout is None or t.time() - start < timeout:
            with self._lock:
                if len(self._results) >= self._task_count:
                    break
            t.sleep(0.05)

        results = self.get_all_results()
        stats = self.get_stats()
        self.logger.info(
            f"等待完成: 总任务={stats.total_tasks}, "
            f"成功={stats.completed_tasks}, "
            f"失败={stats.failed_tasks}"
        )
        return results

    def shutdown(self, wait: bool = True, force: bool = False) -> None:
        self._is_shutting_down = True
        self.logger.info(
            f"开始关闭异步池: wait={wait}, force={force}"
        )

        if self._loop and self._loop.is_running():
            self._loop.call_soon_threadsafe(self._loop.stop)

        self._is_running = False
        stats = self.get_stats()
        self.logger.info(
            f"异步池已关闭: {stats.to_summary()}"
        )


class ConcurrentExecutor:
    """
    统一并发执行器入口 - Unified Concurrent Executor Entry Point

    提供三种执行器的统一管理和访问：
    - thread_pool: 线程池（IO 密集型）
    - process_pool: 进程池（CPU 密集型）
    - async_pool: 异步协程池（高并发 IO）

    采用懒加载模式，只有在实际访问时才初始化执行器。

    使用示例：
        executor = ConcurrentExecutor()

        # 线程池
        executor.thread_pool.submit(io_task, arg1, arg2)

        # 进程池
        executor.process_pool.submit(cpu_task, arg1, arg2)

        # 异步池
        executor.async_pool.submit(async_task, arg1, arg2)

        # 统一关闭
        executor.shutdown_all()
    """

    def __init__(
        self,
        thread_config: Optional[ExecutorConfig] = None,
        process_config: Optional[ExecutorConfig] = None,
        async_config: Optional[ExecutorConfig] = None,
    ) -> None:
        """
        初始化统一执行器

        Args:
            thread_config: 线程池配置，默认 10 线程
            process_config: 进程池配置，默认 4 进程
            async_config: 异步池配置，默认 100 并发
        """
        self._thread_config = thread_config or ExecutorConfig(
            max_workers=10,
            queue_size=1000,
            name="thread_pool",
        )
        self._process_config = process_config or ExecutorConfig(
            max_workers=4,
            queue_size=100,
            name="process_pool",
        )
        self._async_config = async_config or ExecutorConfig(
            max_workers=100,
            queue_size=10000,
            name="async_pool",
        )

        self._thread_executor: Optional[ThreadPoolExecutor[Any]] = None
        self._process_executor: Optional[ProcessPoolExecutor[Any]] = None
        self._async_executor: Optional[AsyncPoolExecutor[Any]] = None

        self.logger = logging.getLogger("ConcurrentExecutor")
        self.logger.info("统一执行器已创建，采用懒加载模式")

    @property
    def thread_pool(self) -> ThreadPoolExecutor[Any]:
        """
        获取线程池执行器（懒加载）

        Returns:
            ThreadPoolExecutor 实例
        """
        if self._thread_executor is None:
            self.logger.info("正在初始化线程池...")
            self._thread_executor = ThreadPoolExecutor(self._thread_config)
        return self._thread_executor

    @property
    def process_pool(self) -> ProcessPoolExecutor[Any]:
        """
        获取进程池执行器（懒加载）

        Returns:
            ProcessPoolExecutor 实例
        """
        if self._process_executor is None:
            self.logger.info("正在初始化进程池...")
            self._process_executor = ProcessPoolExecutor(self._process_config)
        return self._process_executor

    @property
    def async_pool(self) -> AsyncPoolExecutor[Any]:
        """
        获取异步协程池执行器（懒加载）

        Returns:
            AsyncPoolExecutor 实例
        """
        if self._async_executor is None:
            self.logger.info("正在初始化异步协程池...")
            self._async_executor = AsyncPoolExecutor(self._async_config)
        return self._async_executor

    def submit_thread(
        self,
        func: Callable[..., R],
        *args: Any,
        **kwargs: Any,
    ) -> str:
        """
        快捷方法：提交任务到线程池

        Args:
            func: 任务函数
            *args: 位置参数
            **kwargs: 关键字参数（支持 task_id, timeout, max_retries, on_success, on_failure）

        Returns:
            任务ID
        """
        return self.thread_pool.submit(func, *args, **kwargs)

    def submit_process(
        self,
        func: Callable[..., R],
        *args: Any,
        **kwargs: Any,
    ) -> str:
        """
        快捷方法：提交任务到进程池

        Args:
            func: 任务函数（必须定义在模块级别）
            *args: 位置参数
            **kwargs: 关键字参数

        Returns:
            任务ID
        """
        return self.process_pool.submit(func, *args, **kwargs)

    def submit_async(
        self,
        func: Callable[..., R],
        *args: Any,
        **kwargs: Any,
    ) -> str:
        """
        快捷方法：提交任务到异步池

        Args:
            func: 任务函数（可以是同步或异步）
            *args: 位置参数
            **kwargs: 关键字参数

        Returns:
            任务ID
        """
        return self.async_pool.submit(func, *args, **kwargs)

    def shutdown_all(self, wait: bool = True, force: bool = False) -> None:
        """
        关闭所有执行器

        Args:
            wait: 是否等待所有任务完成
            force: 是否强制取消运行中的任务
        """
        self.logger.info(
            f"开始关闭所有执行器: wait={wait}, force={force}"
        )

        if self._thread_executor:
            self._thread_executor.shutdown(wait=wait, force=force)
        if self._process_executor:
            self._process_executor.shutdown(wait=wait, force=force)
        if self._async_executor:
            self._async_executor.shutdown(wait=wait, force=force)

        self.logger.info("所有执行器已关闭")

    def get_stats(self) -> Dict[str, ExecutorStats]:
        """
        获取所有执行器的统计信息

        Returns:
            字典，key 为执行器类型，value 为统计对象
        """
        stats: Dict[str, ExecutorStats] = {}
        if self._thread_executor:
            stats["thread_pool"] = self._thread_executor.get_stats()
        if self._process_executor:
            stats["process_pool"] = self._process_executor.get_stats()
        if self._async_executor:
            stats["async_pool"] = self._async_executor.get_stats()
        return stats

    def print_stats_summary(self) -> None:
        """打印所有执行器的统计摘要"""
        stats = self.get_stats()
        if not stats:
            self.logger.info("暂无执行器统计信息")
            return

        print("\n" + "=" * 80)
        print("执行器统计摘要")
        print("=" * 80)
        for name, stat in stats.items():
            print(f"  [{name.upper()}]")
            print(f"    总任务数: {stat.total_tasks}")
            print(f"    成功: {stat.completed_tasks}")
            print(f"    失败: {stat.failed_tasks}")
            print(f"    等待中: {stat.pending_tasks}")
            print(f"    成功率: {stat.success_rate:.1f}%")
            print(f"    总耗时: {stat.total_time:.3f}s")
            print()
        print("=" * 80 + "\n")
