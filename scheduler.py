import logging
import threading
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import (
    Any, Callable, Dict, Generic, List, Optional,
    Tuple, TypeVar, Union
)

from executors import (
    ConcurrentExecutor,
    ExecutorConfig,
    TaskResult,
    TaskStatus
)

T = TypeVar('T')
R = TypeVar('R')

logging.basicConfig(
    level=logging.INFO,
    format='[%(asctime)s] [%(levelname)s] [%(name)s] - %(message)s'
)


class SchedulerTaskStatus(Enum):
    PENDING = "pending"
    WAITING = "waiting"
    READY = "ready"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    CANCELLED = "cancelled"


class ExecutorType(Enum):
    THREAD = "thread"
    PROCESS = "process"
    ASYNC = "async"


@dataclass
class TaskGroupResult:
    group_id: str
    task_results: Dict[str, TaskResult]
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    execution_time: float = 0.0
    
    @property
    def all_success(self) -> bool:
        return all(r.success for r in self.task_results.values())
    
    @property
    def success_count(self) -> int:
        return sum(1 for r in self.task_results.values() if r.success)
    
    @property
    def failure_count(self) -> int:
        return sum(1 for r in self.task_results.values() if not r.success)


class TaskScheduler:
    def __init__(self, executor: Optional[ConcurrentExecutor] = None):
        self._executor = executor or ConcurrentExecutor()
        self._lock = threading.Lock()
        self._task_funcs: Dict[str, Callable] = {}
        self._task_args: Dict[str, Tuple] = {}
        self._task_kwargs: Dict[str, Dict] = {}
        self._task_deps: Dict[str, List[str]] = {}
        self._task_executor: Dict[str, ExecutorType] = {}
        self._task_status: Dict[str, SchedulerTaskStatus] = {}
        self._task_results: Dict[str, TaskResult] = {}
        self._task_callbacks_success: Dict[str, Callable] = {}
        self._task_callbacks_failure: Dict[str, Callable] = {}
        self._task_groups: Dict[str, List[str]] = {}
        self._executor_task_id_map: Dict[str, str] = {}
        
        self._is_running = False
        self._scheduler_thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self.logger = logging.getLogger("TaskScheduler")
        self._completed_event = threading.Event()
    
    def _generate_task_id(self) -> str:
        return f"sched-{uuid.uuid4().hex[:8]}"
    
    def add_task(
        self,
        func: Callable[..., R],
        *args,
        task_id: Optional[str] = None,
        dependencies: Optional[List[str]] = None,
        executor_type: ExecutorType = ExecutorType.THREAD,
        timeout: Optional[float] = None,
        max_retries: int = 0,
        on_success: Optional[Callable[[TaskResult[R]], None]] = None,
        on_failure: Optional[Callable[[TaskResult[R]], None]] = None,
        **kwargs
    ) -> str:
        tid = task_id or self._generate_task_id()
        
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
            f"Added task {tid} with dependencies: {self._task_deps[tid]}, executor: {executor_type.value}"
        )
        
        self._ensure_scheduler_running()
        
        return tid
    
    def add_task_group(
        self,
        tasks: List[Tuple[Callable, Tuple, Dict]],
        executor_type: ExecutorType = ExecutorType.THREAD,
        timeout: Optional[float] = None,
        max_retries: int = 0
    ) -> Tuple[str, List[str]]:
        group_id = f"group-{uuid.uuid4().hex[:8]}"
        task_ids = []
        
        with self._lock:
            for func, args, kwargs in tasks:
                task_id = f"{group_id}-{uuid.uuid4().hex[:6]}"
                self._task_funcs[task_id] = func
                self._task_args[task_id] = args
                self._task_kwargs[task_id] = kwargs
                self._task_deps[task_id] = []
                self._task_executor[task_id] = executor_type
                self._task_status[task_id] = SchedulerTaskStatus.PENDING
                task_ids.append(task_id)
            
            self._task_groups[group_id] = task_ids
        
        self.logger.info(f"Added task group {group_id} with {len(task_ids)} tasks")
        
        self._ensure_scheduler_running()
        
        return group_id, task_ids
    
    def add_sequential_chain(
        self,
        tasks: List[Tuple[Callable, Tuple, Dict]],
        executor_type: ExecutorType = ExecutorType.THREAD,
        timeout: Optional[float] = None,
        max_retries: int = 0
    ) -> Tuple[str, List[str]]:
        group_id = f"chain-{uuid.uuid4().hex[:8]}"
        task_ids = []
        prev_task_id = None
        
        with self._lock:
            for func, args, kwargs in tasks:
                task_id = f"{group_id}-{uuid.uuid4().hex[:6]}"
                deps = [prev_task_id] if prev_task_id else []
                
                self._task_funcs[task_id] = func
                self._task_args[task_id] = args
                self._task_kwargs[task_id] = kwargs
                self._task_deps[task_id] = deps
                self._task_executor[task_id] = executor_type
                self._task_status[task_id] = SchedulerTaskStatus.PENDING
                
                task_ids.append(task_id)
                prev_task_id = task_id
            
            self._task_groups[group_id] = task_ids
        
        self.logger.info(f"Added sequential chain {group_id} with {len(task_ids)} tasks")
        
        self._ensure_scheduler_running()
        
        return group_id, task_ids
    
    def add_parallel_then_join(
        self,
        parallel_tasks: List[Tuple[Callable, Tuple, Dict]],
        join_task: Tuple[Callable, Tuple, Dict],
        parallel_executor: ExecutorType = ExecutorType.THREAD,
        join_executor: ExecutorType = ExecutorType.THREAD,
        timeout: Optional[float] = None,
        max_retries: int = 0
    ) -> Tuple[str, List[str], str]:
        group_id = f"fanout-{uuid.uuid4().hex[:8]}"
        parallel_task_ids = []
        
        with self._lock:
            for func, args, kwargs in parallel_tasks:
                task_id = f"{group_id}-parallel-{uuid.uuid4().hex[:6]}"
                self._task_funcs[task_id] = func
                self._task_args[task_id] = args
                self._task_kwargs[task_id] = kwargs
                self._task_deps[task_id] = []
                self._task_executor[task_id] = parallel_executor
                self._task_status[task_id] = SchedulerTaskStatus.PENDING
                parallel_task_ids.append(task_id)
            
            join_func, join_args, join_kwargs = join_task
            join_task_id = f"{group_id}-join-{uuid.uuid4().hex[:6]}"
            self._task_funcs[join_task_id] = join_func
            self._task_args[join_task_id] = join_args
            self._task_kwargs[join_task_id] = join_kwargs
            self._task_deps[join_task_id] = parallel_task_ids
            self._task_executor[join_task_id] = join_executor
            self._task_status[join_task_id] = SchedulerTaskStatus.PENDING
            
            self._task_groups[group_id] = parallel_task_ids + [join_task_id]
        
        self.logger.info(
            f"Added fan-out pattern {group_id}: {len(parallel_task_ids)} parallel tasks -> 1 join task"
        )
        
        self._ensure_scheduler_running()
        
        return group_id, parallel_task_ids, join_task_id
    
    def _ensure_scheduler_running(self) -> None:
        if not self._is_running:
            self._is_running = True
            self._stop_event.clear()
            self._completed_event.clear()
            self._scheduler_thread = threading.Thread(target=self._scheduler_loop, daemon=True)
            self._scheduler_thread.start()
            self.logger.info("Task scheduler started")
    
    def _check_dependencies(self, task_id: str) -> bool:
        deps = self._task_deps.get(task_id, [])
        for dep_id in deps:
            dep_status = self._task_status.get(dep_id)
            if dep_status is None:
                self.logger.warning(f"Dependency task {dep_id} not found for task {task_id}")
                return False
            if dep_status not in (SchedulerTaskStatus.SUCCESS, SchedulerTaskStatus.FAILED):
                return False
            if dep_status == SchedulerTaskStatus.FAILED:
                self.logger.warning(
                    f"Dependency task {dep_id} failed, marking {task_id} as failed"
                )
                self._task_status[task_id] = SchedulerTaskStatus.FAILED
                return False
        return True
    
    def _submit_task(self, task_id: str) -> None:
        func = self._task_funcs[task_id]
        args = self._task_args[task_id]
        kwargs = self._task_kwargs[task_id]
        executor_type = self._task_executor[task_id]
        
        on_success_wrapper = None
        on_failure_wrapper = None
        
        if task_id in self._task_callbacks_success:
            user_callback = self._task_callbacks_success[task_id]
            def success_callback(result: TaskResult):
                self._handle_task_result(task_id, result)
                try:
                    user_callback(result)
                except Exception as e:
                    self.logger.error(f"User success callback failed: {e}")
            on_success_wrapper = success_callback
        else:
            def success_callback(result: TaskResult):
                self._handle_task_result(task_id, result)
            on_success_wrapper = success_callback
        
        if task_id in self._task_callbacks_failure:
            user_callback = self._task_callbacks_failure[task_id]
            def failure_callback(result: TaskResult):
                self._handle_task_result(task_id, result)
                try:
                    user_callback(result)
                except Exception as e:
                    self.logger.error(f"User failure callback failed: {e}")
            on_failure_wrapper = failure_callback
        else:
            def failure_callback(result: TaskResult):
                self._handle_task_result(task_id, result)
            on_failure_wrapper = failure_callback
        
        self._task_status[task_id] = SchedulerTaskStatus.RUNNING
        
        try:
            if executor_type == ExecutorType.THREAD:
                exec_task_id = self._executor.thread_pool.submit(
                    func, *args,
                    task_id=task_id,
                    on_success=on_success_wrapper,
                    on_failure=on_failure_wrapper,
                    **kwargs
                )
            elif executor_type == ExecutorType.PROCESS:
                exec_task_id = self._executor.process_pool.submit(
                    func, *args,
                    task_id=task_id,
                    **kwargs
                )
                self.logger.warning(
                    "Process pool does not support callbacks directly. "
                    "Results will be polled instead."
                )
            elif executor_type == ExecutorType.ASYNC:
                exec_task_id = self._executor.async_pool.submit(
                    func, *args,
                    task_id=task_id,
                    on_success=on_success_wrapper,
                    on_failure=on_failure_wrapper,
                    **kwargs
                )
            else:
                raise ValueError(f"Unknown executor type: {executor_type}")
            
            with self._lock:
                self._executor_task_id_map[task_id] = exec_task_id
            
            self.logger.info(
                f"Submitted scheduler task {task_id} to {executor_type.value} pool (executor id: {exec_task_id})"
            )
            
        except Exception as e:
            self.logger.error(f"Failed to submit task {task_id}: {e}")
            self._task_status[task_id] = SchedulerTaskStatus.FAILED
    
    def _handle_task_result(self, task_id: str, result: TaskResult) -> None:
        with self._lock:
            self._task_results[task_id] = result
            if result.success:
                self._task_status[task_id] = SchedulerTaskStatus.SUCCESS
            else:
                self._task_status[task_id] = SchedulerTaskStatus.FAILED
        
        self.logger.info(
            f"Task {task_id} completed: {result.status.value}, time={result.execution_time:.3f}s"
        )
    
    def _scheduler_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                ready_tasks = []
                process_poll_tasks = []
                
                with self._lock:
                    for task_id in list(self._task_funcs.keys()):
                        status = self._task_status.get(task_id)
                        
                        if status in (SchedulerTaskStatus.PENDING, SchedulerTaskStatus.WAITING):
                            if self._check_dependencies(task_id):
                                self._task_status[task_id] = SchedulerTaskStatus.READY
                                ready_tasks.append(task_id)
                            else:
                                self._task_status[task_id] = SchedulerTaskStatus.WAITING
                        
                        elif status == SchedulerTaskStatus.RUNNING:
                            exec_task_id = self._executor_task_id_map.get(task_id)
                            if exec_task_id:
                                executor_type = self._task_executor[task_id]
                                if executor_type == ExecutorType.PROCESS:
                                    process_poll_tasks.append((task_id, exec_task_id))
                
                for task_id in ready_tasks:
                    try:
                        self._submit_task(task_id)
                    except Exception as e:
                        self.logger.error(f"Failed to submit task {task_id}: {e}")
                        with self._lock:
                            self._task_status[task_id] = SchedulerTaskStatus.FAILED
                
                for task_id, exec_task_id in process_poll_tasks:
                    try:
                        with self._lock:
                            if task_id in self._task_results:
                                continue
                        
                        result = self._executor.process_pool.get_result(
                            exec_task_id, timeout=0.01
                        )
                        if result:
                            self._handle_task_result(task_id, result)
                    except:
                        pass
                
                with self._lock:
                    all_task_ids = list(self._task_funcs.keys())
                    all_completed = all(
                        self._task_status.get(tid) in (
                            SchedulerTaskStatus.SUCCESS,
                            SchedulerTaskStatus.FAILED,
                            SchedulerTaskStatus.CANCELLED
                        ) for tid in all_task_ids
                    )
                    
                    if all_completed and all_task_ids and not self._completed_event.is_set():
                        self.logger.info("All scheduler tasks completed")
                        self._completed_event.set()
                
            except Exception as e:
                self.logger.error(f"Scheduler loop error: {e}")
            
            time.sleep(0.05)
    
    def wait_all(self, timeout: Optional[float] = None) -> Dict[str, Any]:
        import time as t
        
        start = t.time()
        while timeout is None or t.time() - start < timeout:
            all_completed = False
            with self._lock:
                all_task_ids = list(self._task_funcs.keys())
                if all_task_ids:
                    all_completed = all(
                        self._task_status.get(tid) in (
                            SchedulerTaskStatus.SUCCESS,
                            SchedulerTaskStatus.FAILED,
                            SchedulerTaskStatus.CANCELLED
                        ) for tid in all_task_ids
                    )
            
            if all_completed:
                return self._get_all_tasks_info()
            
            t.sleep(0.1)
        
        self.logger.warning(f"Wait timed out after {timeout}s")
        return self._get_all_tasks_info()
    
    def _get_all_tasks_info(self) -> Dict[str, Any]:
        class TaskInfo:
            def __init__(self, task_id: str, status: SchedulerTaskStatus, result: Optional[TaskResult]):
                self.task_id = task_id
                self.status = status
                self.result = result
        
        result_dict = {}
        with self._lock:
            for task_id in self._task_funcs.keys():
                result_dict[task_id] = TaskInfo(
                    task_id=task_id,
                    status=self._task_status.get(task_id, SchedulerTaskStatus.PENDING),
                    result=self._task_results.get(task_id)
                )
        
        return result_dict
    
    def get_task_status(self, task_id: str) -> Optional[SchedulerTaskStatus]:
        with self._lock:
            return self._task_status.get(task_id)
    
    def get_task_result(self, task_id: str) -> Optional[TaskResult]:
        with self._lock:
            return self._task_results.get(task_id)
    
    def get_group_results(self, group_id: str) -> Optional[TaskGroupResult]:
        with self._lock:
            task_ids = self._task_groups.get(group_id)
            if not task_ids:
                return None
            
            task_results_dict = {}
            start_time = None
            end_time = None
            
            for task_id in task_ids:
                result = self._task_results.get(task_id)
                if result:
                    task_results_dict[task_id] = result
                    if result.start_time:
                        if start_time is None or result.start_time < start_time:
                            start_time = result.start_time
                    if result.end_time:
                        if end_time is None or result.end_time > end_time:
                            end_time = result.end_time
            
            execution_time = 0.0
            if start_time and end_time:
                execution_time = (end_time - start_time).total_seconds()
            
            return TaskGroupResult(
                group_id=group_id,
                task_results=task_results_dict,
                start_time=start_time,
                end_time=end_time,
                execution_time=execution_time
            )
    
    def shutdown(self, wait: bool = True, force: bool = False) -> None:
        self._stop_event.set()
        self._is_running = False
        self._executor.shutdown_all(wait=wait, force=force)
        self.logger.info("Task scheduler shutdown complete")


class Aggregator:
    def __init__(self):
        self._results: Dict[str, Any] = {}
        self._lock = threading.Lock()
    
    def add_result(self, task_id: str, result: Any) -> None:
        with self._lock:
            self._results[task_id] = result
    
    def get_results(self) -> Dict[str, Any]:
        with self._lock:
            return dict(self._results)
    
    def get_values(self) -> List[Any]:
        with self._lock:
            return list(self._results.values())


class JoinFunction:
    def __init__(self, aggregator: Aggregator, join_func: Callable[[List[Any]], Any]):
        self.aggregator = aggregator
        self.join_func = join_func
    
    def __call__(self, *args, **kwargs) -> Any:
        values = self.aggregator.get_values()
        return self.join_func(values)
