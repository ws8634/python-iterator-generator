"""
任务调度器模块 - Task Scheduler Module

本模块提供任务依赖编排功能，支持：
1. 顺序执行链：B 任务等待 A 任务完成后执行
2. 并行后汇聚：多任务并行执行，全部完成后执行汇聚任务

核心特性：
- 基于依赖图的任务调度
- 自动检测就绪任务
- 支持多种执行器类型
- 统一的结果收集和状态管理

作者: Production Grade
版本: 1.0.0
"""

import logging
import threading
import time
import uuid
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

from executors import (
    ConcurrentExecutor,
    ExecutorConfig,
    TaskResult,
    TaskStatus,
)

T = TypeVar("T")
R = TypeVar("R")

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] [%(levelname)s] [%(name)s] - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)


class SchedulerTaskStatus(Enum):
    """调度器任务状态枚举 - Scheduler Task Status Enumeration"""

    PENDING = "pending"
    WAITING = "waiting"
    READY = "ready"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    CANCELLED = "cancelled"


class ExecutorType(Enum):
    """执行器类型枚举 - Executor Type Enumeration"""

    THREAD = "thread"
    PROCESS = "process"
    ASYNC = "async"


@dataclass
class TaskGroupResult:
    """
    任务组结果数据类 - Task Group Result Data Class

    封装一组相关任务的执行结果，用于顺序链和并行后汇聚模式。
    """

    group_id: str
    task_results: Dict[str, TaskResult[Any]]
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    execution_time: float = 0.0

    @property
    def all_success(self) -> bool:
        """所有任务是否都成功完成"""
        return all(r.success for r in self.task_results.values())

    @property
    def success_count(self) -> int:
        """成功完成的任务数量"""
        return sum(1 for r in self.task_results.values() if r.success)

    @property
    def failure_count(self) -> int:
        """失败的任务数量"""
        return sum(1 for r in self.task_results.values() if not r.success)

    def to_summary(self) -> Dict[str, Any]:
        """转换为摘要字典"""
        return {
            "group_id": self.group_id,
            "total_tasks": len(self.task_results),
            "success_count": self.success_count,
            "failure_count": self.failure_count,
            "all_success": self.all_success,
            "execution_time": round(self.execution_time, 4),
        }


@dataclass
class SchedulerStats:
    """
    调度器统计信息 - Scheduler Statistics

    用于收集和展示调度器的运行状态。
    """

    total_tasks: int
    completed_tasks: int
    failed_tasks: int
    pending_tasks: int
    running_tasks: int
    total_time: float
    success_rate: float

    def to_summary(self) -> str:
        """生成统计摘要字符串"""
        return (
            f"调度器统计: 总任务={self.total_tasks}, "
            f"成功={self.completed_tasks}, "
            f"失败={self.failed_tasks}, "
            f"运行中={self.running_tasks}, "
            f"等待中={self.pending_tasks}, "
            f"成功率={self.success_rate:.1f}%, "
            f"总耗时={self.total_time:.3f}s"
        )


class TaskScheduler:
    """
    任务调度器 - Task Scheduler

    提供任务依赖编排功能，支持两种核心模式：

    1. 顺序执行链 (Sequential Chain):
       A → B → C
       B 必须等待 A 完成，C 必须等待 B 完成

    2. 并行后汇聚 (Parallel-then-Join / Fan-out/Fan-in):
       [A, B, C] 并行执行 → D 汇聚
       D 必须等待 A、B、C 全部完成

    使用示例：
        scheduler = TaskScheduler()

        # 顺序链
        scheduler.add_sequential_chain([
            (task_a, (), {}),
            (task_b, (), {}),
            (task_c, (), {}),
        ])

        # 并行后汇聚
        scheduler.add_parallel_then_join(
            parallel_tasks=[(fetch_a, (), {}), (fetch_b, (), {})],
            join_task=(aggregate, (), {})
        )

        # 等待完成
        results = scheduler.wait_all()
    """

    def __init__(self, executor: Optional[ConcurrentExecutor] = None) -> None:
        """
        初始化任务调度器

        Args:
            executor: 可选的统一执行器实例，不指定则创建新实例
        """
        self._executor: ConcurrentExecutor = executor or ConcurrentExecutor()
        self._lock: threading.Lock = threading.Lock()

        self._task_funcs: Dict[str, Callable[..., Any]] = {}
        self._task_args: Dict[str, Tuple[Any, ...]] = {}
        self._task_kwargs: Dict[str, Dict[str, Any]] = {}
        self._task_deps: Dict[str, List[str]] = {}
        self._task_executor: Dict[str, ExecutorType] = {}
        self._task_status: Dict[str, SchedulerTaskStatus] = {}
        self._task_results: Dict[str, TaskResult[Any]] = {}
        self._task_callbacks_success: Dict[
            str, Callable[[TaskResult[Any]], None]
        ] = {}
        self._task_callbacks_failure: Dict[
            str, Callable[[TaskResult[Any]], None]
        ] = {}
        self._task_groups: Dict[str, List[str]] = {}
        self._executor_task_id_map: Dict[str, str] = {}

        self._is_running: bool = False
        self._scheduler_thread: Optional[threading.Thread] = None
        self._stop_event: threading.Event = threading.Event()
        self._completed_event: threading.Event = threading.Event()
        self._start_time: Optional[datetime] = None

        self.logger: logging.Logger = logging.getLogger("TaskScheduler")

    def _generate_task_id(self) -> str:
        """生成唯一任务ID"""
        return f"sched-{uuid.uuid4().hex[:8]}"

    def add_task(
        self,
        func: Callable[..., R],
        *args: Any,
        task_id: Optional[str] = None,
        dependencies: Optional[List[str]] = None,
        executor_type: ExecutorType = ExecutorType.THREAD,
        timeout: Optional[float] = None,
        max_retries: int = 0,
        on_success: Optional[Callable[[TaskResult[R]], None]] = None,
        on_failure: Optional[Callable[[TaskResult[R]], None]] = None,
        **kwargs: Any,
    ) -> str:
        """
        添加单个任务到调度器

        Args:
            func: 要执行的任务函数
            *args: 位置参数
            task_id: 可选的任务ID，不指定则自动生成
            dependencies: 依赖的任务ID列表，这些任务必须先完成
            executor_type: 执行器类型（THREAD/PROCESS/ASYNC）
            timeout: 任务超时时间
            max_retries: 最大重试次数
            on_success: 成功回调函数
            on_failure: 失败回调函数
            **kwargs: 关键字参数

        Returns:
            任务ID字符串
        """
        tid: str = task_id or self._generate_task_id()

        with self._lock:
            self._task_funcs[tid] = func
            self._task_args[tid] = args
            self._task_kwargs[tid] = kwargs
            self._task_deps[tid] = dependencies or []
            self._task_executor[tid] = executor_type
            self._task_status[tid] = SchedulerTaskStatus.PENDING
            if on_success:
                self._task_callbacks_success[tid] = on_success
            if on_failure:
                self._task_callbacks_failure[tid] = on_failure

        self.logger.info(
            f"已添加任务 {tid}: "
            f"依赖={self._task_deps[tid]}, "
            f"执行器={executor_type.value}"
        )

        self._ensure_scheduler_running()

        return tid

    def add_task_group(
        self,
        tasks: List[Tuple[Callable[..., Any], Tuple[Any, ...], Dict[str, Any]]],
        executor_type: ExecutorType = ExecutorType.THREAD,
        timeout: Optional[float] = None,
        max_retries: int = 0,
    ) -> Tuple[str, List[str]]:
        """
        添加并行任务组（无依赖关系）

        Args:
            tasks: 任务列表，每个元素为 (函数, 参数元组, 关键字参数字典)
            executor_type: 执行器类型
            timeout: 每个任务的超时时间
            max_retries: 每个任务的最大重试次数

        Returns:
            (任务组ID, 任务ID列表) 元组
        """
        group_id: str = f"group-{uuid.uuid4().hex[:8]}"
        task_ids: List[str] = []

        with self._lock:
            for func, args, kwargs in tasks:
                task_id: str = f"{group_id}-{uuid.uuid4().hex[:6]}"
                self._task_funcs[task_id] = func
                self._task_args[task_id] = args
                self._task_kwargs[task_id] = kwargs
                self._task_deps[task_id] = []
                self._task_executor[task_id] = executor_type
                self._task_status[task_id] = SchedulerTaskStatus.PENDING
                task_ids.append(task_id)

            self._task_groups[group_id] = task_ids

        self.logger.info(
            f"已添加并行任务组 {group_id}: 共 {len(task_ids)} 个任务"
        )

        self._ensure_scheduler_running()

        return group_id, task_ids

    def add_sequential_chain(
        self,
        tasks: List[Tuple[Callable[..., Any], Tuple[Any, ...], Dict[str, Any]]],
        executor_type: ExecutorType = ExecutorType.THREAD,
        timeout: Optional[float] = None,
        max_retries: int = 0,
    ) -> Tuple[str, List[str]]:
        """
        添加顺序执行链

        任务按顺序执行：Task 0 → Task 1 → Task 2 → ...
        每个任务必须等待前一个任务完成后才能开始。

        Args:
            tasks: 任务列表，按执行顺序排列
            executor_type: 执行器类型
            timeout: 每个任务的超时时间
            max_retries: 每个任务的最大重试次数

        Returns:
            (任务组ID, 任务ID列表) 元组

        示例：
            scheduler.add_sequential_chain([
                (prepare_data, (), {}),      # 首先执行
                (process_data, (), {}),      # 等待 prepare_data 完成
                (generate_result, (), {}),   # 等待 process_data 完成
            ])
        """
        group_id: str = f"chain-{uuid.uuid4().hex[:8]}"
        task_ids: List[str] = []
        prev_task_id: Optional[str] = None

        with self._lock:
            for func, args, kwargs in tasks:
                task_id: str = f"{group_id}-{uuid.uuid4().hex[:6]}"
                deps: List[str] = [prev_task_id] if prev_task_id else []

                self._task_funcs[task_id] = func
                self._task_args[task_id] = args
                self._task_kwargs[task_id] = kwargs
                self._task_deps[task_id] = deps
                self._task_executor[task_id] = executor_type
                self._task_status[task_id] = SchedulerTaskStatus.PENDING

                task_ids.append(task_id)
                prev_task_id = task_id

            self._task_groups[group_id] = task_ids

        self.logger.info(
            f"已添加顺序执行链 {group_id}: "
            f"共 {len(task_ids)} 个任务，执行顺序: {' → '.join(task_ids)}"
        )

        self._ensure_scheduler_running()

        return group_id, task_ids

    def add_parallel_then_join(
        self,
        parallel_tasks: List[Tuple[Callable[..., Any], Tuple[Any, ...], Dict[str, Any]]],
        join_task: Tuple[Callable[..., Any], Tuple[Any, ...], Dict[str, Any]],
        parallel_executor: ExecutorType = ExecutorType.THREAD,
        join_executor: ExecutorType = ExecutorType.THREAD,
        timeout: Optional[float] = None,
        max_retries: int = 0,
    ) -> Tuple[str, List[str], str]:
        """
        添加并行后汇聚模式 (Fan-out/Fan-in)

        所有并行任务同时执行，全部完成后执行汇聚任务。

        Args:
            parallel_tasks: 并行执行的任务列表
            join_task: 汇聚任务（等待所有并行任务完成后执行）
            parallel_executor: 并行任务使用的执行器类型
            join_executor: 汇聚任务使用的执行器类型
            timeout: 每个任务的超时时间
            max_retries: 每个任务的最大重试次数

        Returns:
            (任务组ID, 并行任务ID列表, 汇聚任务ID) 元组

        示例：
            scheduler.add_parallel_then_join(
                parallel_tasks=[
                    (fetch_user_data, (), {}),
                    (fetch_order_data, (), {}),
                    (fetch_product_data, (), {}),
                ],
                join_task=(aggregate_results, (), {})
            )
        """
        group_id: str = f"fanout-{uuid.uuid4().hex[:8]}"
        parallel_task_ids: List[str] = []

        with self._lock:
            for func, args, kwargs in parallel_tasks:
                task_id: str = f"{group_id}-parallel-{uuid.uuid4().hex[:6]}"
                self._task_funcs[task_id] = func
                self._task_args[task_id] = args
                self._task_kwargs[task_id] = kwargs
                self._task_deps[task_id] = []
                self._task_executor[task_id] = parallel_executor
                self._task_status[task_id] = SchedulerTaskStatus.PENDING
                parallel_task_ids.append(task_id)

            join_func, join_args, join_kwargs = join_task
            join_task_id: str = f"{group_id}-join-{uuid.uuid4().hex[:6]}"
            self._task_funcs[join_task_id] = join_func
            self._task_args[join_task_id] = join_args
            self._task_kwargs[join_task_id] = join_kwargs
            self._task_deps[join_task_id] = parallel_task_ids
            self._task_executor[join_task_id] = join_executor
            self._task_status[join_task_id] = SchedulerTaskStatus.PENDING

            self._task_groups[group_id] = parallel_task_ids + [join_task_id]

        self.logger.info(
            f"已添加并行后汇聚模式 {group_id}: "
            f"{len(parallel_task_ids)} 个并行任务 → 1 个汇聚任务"
        )

        self._ensure_scheduler_running()

        return group_id, parallel_task_ids, join_task_id

    def _ensure_scheduler_running(self) -> None:
        """确保调度器循环线程正在运行"""
        if not self._is_running:
            self._is_running = True
            self._start_time = datetime.now()
            self._stop_event.clear()
            self._completed_event.clear()
            self._scheduler_thread = threading.Thread(
                target=self._scheduler_loop,
                daemon=True,
                name="TaskScheduler-Loop",
            )
            self._scheduler_thread.start()
            self.logger.info("任务调度器已启动")

    def _check_dependencies(self, task_id: str) -> bool:
        """
        检查任务的所有依赖是否已满足

        Args:
            task_id: 要检查的任务ID

        Returns:
            True 如果所有依赖都已成功完成，False 否则

        注意：
            - 如果任何依赖任务失败，当前任务也会被标记为失败
            - 如果依赖任务不存在，返回 False
        """
        deps: List[str] = self._task_deps.get(task_id, [])
        for dep_id in deps:
            dep_status: Optional[SchedulerTaskStatus] = self._task_status.get(dep_id)

            if dep_status is None:
                self.logger.warning(
                    f"任务 {task_id} 的依赖任务 {dep_id} 不存在"
                )
                return False

            if dep_status not in (
                SchedulerTaskStatus.SUCCESS,
                SchedulerTaskStatus.FAILED,
            ):
                return False

            if dep_status == SchedulerTaskStatus.FAILED:
                self.logger.warning(
                    f"任务 {task_id} 的依赖任务 {dep_id} 失败，"
                    f"标记当前任务为失败"
                )
                self._task_status[task_id] = SchedulerTaskStatus.FAILED
                return False

        return True

    def _submit_task(self, task_id: str) -> None:
        """
        提交任务到底层执行器

        Args:
            task_id: 要提交的任务ID

        注意：
            - 进程池不支持直接传递回调函数（需要 pickle 序列化）
            - 进程池的结果通过轮询方式获取
        """
        func: Callable[..., Any] = self._task_funcs[task_id]
        args: Tuple[Any, ...] = self._task_args[task_id]
        kwargs: Dict[str, Any] = self._task_kwargs[task_id]
        executor_type: ExecutorType = self._task_executor[task_id]

        def make_callback(
            tid: str,
            user_callback: Optional[Callable[[TaskResult[Any]], None]],
            is_success: bool,
        ) -> Callable[[TaskResult[Any]], None]:
            """创建包装后的回调函数"""

            def callback(result: TaskResult[Any]) -> None:
                self._handle_task_result(tid, result)
                if user_callback:
                    try:
                        user_callback(result)
                    except Exception as e:
                        self.logger.error(
                            f"任务 {tid} 的用户{'成功' if is_success else '失败'}回调执行失败: {e}"
                        )

            return callback

        on_success_wrapper: Callable[[TaskResult[Any]], None] = make_callback(
            task_id,
            self._task_callbacks_success.get(task_id),
            is_success=True,
        )
        on_failure_wrapper: Callable[[TaskResult[Any]], None] = make_callback(
            task_id,
            self._task_callbacks_failure.get(task_id),
            is_success=False,
        )

        self._task_status[task_id] = SchedulerTaskStatus.RUNNING

        try:
            exec_task_id: str

            if executor_type == ExecutorType.THREAD:
                exec_task_id = self._executor.thread_pool.submit(
                    func,
                    *args,
                    task_id=task_id,
                    on_success=on_success_wrapper,
                    on_failure=on_failure_wrapper,
                    **kwargs,
                )
            elif executor_type == ExecutorType.PROCESS:
                exec_task_id = self._executor.process_pool.submit(
                    func,
                    *args,
                    task_id=task_id,
                    **kwargs,
                )
                self.logger.warning(
                    f"任务 {task_id}: 进程池不支持直接传递回调，将通过轮询获取结果"
                )
            elif executor_type == ExecutorType.ASYNC:
                exec_task_id = self._executor.async_pool.submit(
                    func,
                    *args,
                    task_id=task_id,
                    on_success=on_success_wrapper,
                    on_failure=on_failure_wrapper,
                    **kwargs,
                )
            else:
                raise ValueError(f"未知的执行器类型: {executor_type}")

            with self._lock:
                self._executor_task_id_map[task_id] = exec_task_id

            self.logger.info(
                f"已提交调度器任务 {task_id} 到 {executor_type.value} 执行器 "
                f"(执行器任务ID: {exec_task_id})"
            )

        except Exception as e:
            self.logger.error(f"提交任务 {task_id} 失败: {e}")
            self._task_status[task_id] = SchedulerTaskStatus.FAILED

    def _handle_task_result(self, task_id: str, result: TaskResult[Any]) -> None:
        """
        处理任务完成结果

        Args:
            task_id: 任务ID
            result: 任务结果对象
        """
        with self._lock:
            self._task_results[task_id] = result
            if result.success:
                self._task_status[task_id] = SchedulerTaskStatus.SUCCESS
            else:
                self._task_status[task_id] = SchedulerTaskStatus.FAILED

        self.logger.info(
            f"任务 {task_id} 完成: "
            f"状态={result.status.value}, "
            f"耗时={result.execution_time:.3f}s"
        )

    def _scheduler_loop(self) -> None:
        """
        调度器主循环

        持续检查任务依赖状态，当依赖满足时提交任务到执行器。

        关键实现细节：
        1. 在锁内收集就绪任务，避免死锁
        2. 在锁外提交任务，避免持有锁时执行耗时操作
        3. 同时检查 PENDING 和 WAITING 状态的任务
        4. 对进程池任务进行轮询获取结果
        """
        while not self._stop_event.is_set():
            try:
                ready_tasks: List[str] = []
                process_poll_tasks: List[Tuple[str, str]] = []

                with self._lock:
                    for task_id in list(self._task_funcs.keys()):
                        status: Optional[SchedulerTaskStatus] = self._task_status.get(
                            task_id
                        )

                        if status in (
                            SchedulerTaskStatus.PENDING,
                            SchedulerTaskStatus.WAITING,
                        ):
                            if self._check_dependencies(task_id):
                                self._task_status[task_id] = SchedulerTaskStatus.READY
                                ready_tasks.append(task_id)
                            else:
                                self._task_status[task_id] = SchedulerTaskStatus.WAITING

                        elif status == SchedulerTaskStatus.RUNNING:
                            exec_task_id: Optional[str] = self._executor_task_id_map.get(
                                task_id
                            )
                            if exec_task_id:
                                executor_type: Optional[ExecutorType] = (
                                    self._task_executor.get(task_id)
                                )
                                if executor_type == ExecutorType.PROCESS:
                                    process_poll_tasks.append((task_id, exec_task_id))

                for task_id in ready_tasks:
                    try:
                        self._submit_task(task_id)
                    except Exception as e:
                        self.logger.error(f"提交任务 {task_id} 失败: {e}")
                        with self._lock:
                            self._task_status[task_id] = SchedulerTaskStatus.FAILED

                for task_id, exec_task_id in process_poll_tasks:
                    try:
                        with self._lock:
                            if task_id in self._task_results:
                                continue

                        result: TaskResult[Any] = self._executor.process_pool.get_result(
                            exec_task_id, timeout=0.01
                        )
                        if result and result.status in (
                            TaskStatus.SUCCESS,
                            TaskStatus.FAILED,
                        ):
                            self._handle_task_result(task_id, result)
                    except Exception:
                        pass

                with self._lock:
                    all_task_ids: List[str] = list(self._task_funcs.keys())
                    all_completed: bool = all(
                        self._task_status.get(tid)
                        in (
                            SchedulerTaskStatus.SUCCESS,
                            SchedulerTaskStatus.FAILED,
                            SchedulerTaskStatus.CANCELLED,
                        )
                        for tid in all_task_ids
                    )

                    if (
                        all_completed
                        and all_task_ids
                        and not self._completed_event.is_set()
                    ):
                        self.logger.info("所有调度器任务已完成")
                        self._completed_event.set()

            except Exception as e:
                self.logger.error(f"调度器循环错误: {e}")

            time.sleep(0.05)

    def wait_all(self, timeout: Optional[float] = None) -> Dict[str, Any]:
        """
        等待所有任务完成

        Args:
            timeout: 最大等待时间（秒），None 表示无限等待

        Returns:
            任务信息字典，key 为任务ID，value 包含状态和结果
        """
        import time as t

        start: float = t.time()
        while timeout is None or t.time() - start < timeout:
            all_completed: bool = False
            with self._lock:
                all_task_ids: List[str] = list(self._task_funcs.keys())
                if all_task_ids:
                    all_completed = all(
                        self._task_status.get(tid)
                        in (
                            SchedulerTaskStatus.SUCCESS,
                            SchedulerTaskStatus.FAILED,
                            SchedulerTaskStatus.CANCELLED,
                        )
                        for tid in all_task_ids
                    )

            if all_completed:
                return self._get_all_tasks_info()

            t.sleep(0.1)

        self.logger.warning(f"等待所有任务完成超时: {timeout}s")
        return self._get_all_tasks_info()

    def _get_all_tasks_info(self) -> Dict[str, Any]:
        """
        获取所有任务的信息

        Returns:
            任务信息字典
        """

        @dataclass
        class TaskInfo:
            task_id: str
            status: SchedulerTaskStatus
            result: Optional[TaskResult[Any]]

        result_dict: Dict[str, Any] = {}
        with self._lock:
            for task_id in self._task_funcs.keys():
                result_dict[task_id] = TaskInfo(
                    task_id=task_id,
                    status=self._task_status.get(
                        task_id, SchedulerTaskStatus.PENDING
                    ),
                    result=self._task_results.get(task_id),
                )

        return result_dict

    def get_task_status(self, task_id: str) -> Optional[SchedulerTaskStatus]:
        """
        获取指定任务的状态

        Args:
            task_id: 任务ID

        Returns:
            任务状态，如果任务不存在则返回 None
        """
        with self._lock:
            return self._task_status.get(task_id)

    def get_task_result(self, task_id: str) -> Optional[TaskResult[Any]]:
        """
        获取指定任务的结果

        Args:
            task_id: 任务ID

        Returns:
            任务结果，如果任务不存在或未完成则返回 None
        """
        with self._lock:
            return self._task_results.get(task_id)

    def get_group_results(self, group_id: str) -> Optional[TaskGroupResult]:
        """
        获取任务组的结果

        Args:
            group_id: 任务组ID

        Returns:
            TaskGroupResult 对象，如果任务组不存在则返回 None
        """
        with self._lock:
            task_ids: Optional[List[str]] = self._task_groups.get(group_id)
            if not task_ids:
                return None

            task_results_dict: Dict[str, TaskResult[Any]] = {}
            start_time: Optional[datetime] = None
            end_time: Optional[datetime] = None

            for task_id in task_ids:
                result: Optional[TaskResult[Any]] = self._task_results.get(task_id)
                if result:
                    task_results_dict[task_id] = result
                    if result.start_time:
                        if start_time is None or result.start_time < start_time:
                            start_time = result.start_time
                    if result.end_time:
                        if end_time is None or result.end_time > end_time:
                            end_time = result.end_time

            execution_time: float = 0.0
            if start_time and end_time:
                execution_time = (end_time - start_time).total_seconds()

            return TaskGroupResult(
                group_id=group_id,
                task_results=task_results_dict,
                start_time=start_time,
                end_time=end_time,
                execution_time=execution_time,
            )

    def get_stats(self) -> SchedulerStats:
        """
        获取调度器统计信息

        Returns:
            SchedulerStats 统计对象
        """
        with self._lock:
            total_tasks: int = len(self._task_funcs)
            completed: int = 0
            failed: int = 0
            running: int = 0
            pending: int = 0

            for status in self._task_status.values():
                if status == SchedulerTaskStatus.SUCCESS:
                    completed += 1
                elif status == SchedulerTaskStatus.FAILED:
                    failed += 1
                elif status == SchedulerTaskStatus.RUNNING:
                    running += 1
                else:
                    pending += 1

            total: int = completed + failed
            success_rate: float = (completed / total * 100) if total > 0 else 0.0

            total_time: float = 0.0
            if self._start_time:
                total_time = (datetime.now() - self._start_time).total_seconds()

            return SchedulerStats(
                total_tasks=total_tasks,
                completed_tasks=completed,
                failed_tasks=failed,
                pending_tasks=pending,
                running_tasks=running,
                total_time=total_time,
                success_rate=success_rate,
            )

    def shutdown(self, wait: bool = True, force: bool = False) -> None:
        """
        关闭调度器

        Args:
            wait: 是否等待所有任务完成
            force: 是否强制取消运行中的任务
        """
        self._stop_event.set()
        self._is_running = False
        self._executor.shutdown_all(wait=wait, force=force)

        stats: SchedulerStats = self.get_stats()
        self.logger.info(f"调度器已关闭: {stats.to_summary()}")


class Aggregator:
    """
    结果聚合器 - Result Aggregator

    用于并行后汇聚模式中，收集多个并行任务的结果。

    使用示例：
        aggregator = Aggregator()

        def parallel_task_1():
            result = do_something()
            aggregator.add_result("task1", result)
            return result

        def join_task():
            all_results = aggregator.get_results()
            return process(all_results)
    """

    def __init__(self) -> None:
        self._results: Dict[str, Any] = {}
        self._lock: threading.Lock = threading.Lock()

    def add_result(self, task_id: str, result: Any) -> None:
        """
        添加任务结果

        Args:
            task_id: 任务ID
            result: 任务结果值
        """
        with self._lock:
            self._results[task_id] = result

    def get_results(self) -> Dict[str, Any]:
        """
        获取所有结果的副本

        Returns:
            结果字典，key 为任务ID
        """
        with self._lock:
            return dict(self._results)

    def get_values(self) -> List[Any]:
        """
        获取所有结果值的列表

        Returns:
            结果值列表
        """
        with self._lock:
            return list(self._results.values())

    def clear(self) -> None:
        """清除所有结果"""
        with self._lock:
            self._results.clear()


class JoinFunction:
    """
    汇聚函数包装器 - Join Function Wrapper

    将聚合器和汇聚函数组合成可调用对象。

    使用示例：
        aggregator = Aggregator()

        def my_join_func(values):
            return sum(values)

        join_task = JoinFunction(aggregator, my_join_func)
        result = join_task()  # 自动获取聚合器中的值并处理
    """

    def __init__(
        self, aggregator: Aggregator, join_func: Callable[[List[Any]], Any]
    ) -> None:
        """
        初始化汇聚函数包装器

        Args:
            aggregator: 结果聚合器实例
            join_func: 汇聚函数，接受结果列表，返回汇聚结果
        """
        self.aggregator: Aggregator = aggregator
        self.join_func: Callable[[List[Any]], Any] = join_func

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        """
        执行汇聚

        Args:
            *args: 传递给汇聚函数的额外位置参数
            **kwargs: 传递给汇聚函数的额外关键字参数

        Returns:
            汇聚函数的返回值
        """
        values: List[Any] = self.aggregator.get_values()
        return self.join_func(values, *args, **kwargs)
