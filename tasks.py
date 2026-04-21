"""
测试任务模块 - Test Tasks Module

本模块提供各类测试任务函数，用于验证三种并发模型的性能：

1. CPU 密集型任务：
   - 斐波那契数列计算
   - 素数判断
   - 大量数学计算
   - 矩阵乘法
   这些任务应该使用进程池执行。

2. IO 密集型任务：
   - 模拟文件读写
   - 模拟网络请求
   - 模拟数据库查询
   这些任务应该使用线程池执行。

3. 高并发 IO 任务（异步）：
   - 模拟异步 API 调用
   这些任务应该使用 asyncio 执行。

作者: Production Grade
版本: 1.0.0
"""

import asyncio
import math
import random
import time
from typing import (
    Any,
    Callable,
    Dict,
    List,
    Optional,
    Tuple,
    TypeVar,
)

T = TypeVar("T")
R = TypeVar("R")


def fibonacci(n: int) -> int:
    """
    迭代方式计算斐波那契数列第 n 项

    时间复杂度: O(n)
    空间复杂度: O(1)

    Args:
        n: 斐波那契数列的索引（从 0 开始）

    Returns:
        斐波那契数列第 n 项的值

    示例:
        >>> fibonacci(0)
        0
        >>> fibonacci(1)
        1
        >>> fibonacci(10)
        55
    """
    if n <= 1:
        return n
    a, b = 0, 1
    for _ in range(2, n + 1):
        a, b = b, a + b
    return b


def fibonacci_recursive(n: int) -> int:
    """
    递归方式计算斐波那契数列第 n 项

    注意：此方法时间复杂度为 O(2^n)，仅用于测试 CPU 性能

    时间复杂度: O(2^n)
    空间复杂度: O(n)（递归栈深度）

    Args:
        n: 斐波那契数列的索引

    Returns:
        斐波那契数列第 n 项的值

    警告:
        对于 n > 35，此方法可能需要较长时间
    """
    if n <= 1:
        return n
    return fibonacci_recursive(n - 1) + fibonacci_recursive(n - 2)


def is_prime(n: int) -> Tuple[int, bool]:
    """
    判断一个数是否为素数

    使用优化的试除法：
    1. 先检查 2 和 3
    2. 再检查 6k ± 1 形式的数

    时间复杂度: O(√n)

    Args:
        n: 要判断的整数

    Returns:
        (n, is_prime) 元组，is_prime 为 True 表示是素数

    示例:
        >>> is_prime(2)
        (2, True)
        >>> is_prime(4)
        (4, False)
        >>> is_prime(17)
        (17, True)
    """
    if n <= 1:
        return n, False
    if n <= 3:
        return n, True
    if n % 2 == 0 or n % 3 == 0:
        return n, False

    i = 5
    while i * i <= n:
        if n % i == 0 or n % (i + 2) == 0:
            return n, False
        i += 6
    return n, True


def count_primes_in_range(start: int, end: int) -> Tuple[int, int, int]:
    """
    统计指定范围内的素数个数

    Args:
        start: 范围起始值（包含）
        end: 范围结束值（不包含）

    Returns:
        (start, end, count) 元组，count 为素数个数

    示例:
        >>> count_primes_in_range(1, 10)
        (1, 10, 4)  # 2, 3, 5, 7
    """
    count = 0
    for n in range(start, end):
        _, is_p = is_prime(n)
        if is_p:
            count += 1
    return start, end, count


def heavy_computation(iterations: int = 1000000) -> float:
    """
    执行大量数学计算，用于测试 CPU 性能

    计算 sin(i) * cos(i) * sqrt(i + 1) 的累加和

    Args:
        iterations: 迭代次数，默认为 1,000,000

    Returns:
        累加和结果

    示例:
        >>> result = heavy_computation(1000)
        >>> result > 0
        True
    """
    result = 0.0
    for i in range(iterations):
        result += math.sin(i) * math.cos(i) * math.sqrt(i + 1)
    return result


def matrix_multiplication(size: int = 100) -> Tuple[int, float]:
    """
    执行矩阵乘法，用于测试 CPU 性能

    生成两个随机矩阵并计算它们的乘积

    时间复杂度: O(n^3)

    Args:
        size: 矩阵的大小（方阵），默认为 100

    Returns:
        (size, elapsed_time) 元组，elapsed_time 为执行时间（秒）

    示例:
        >>> size, elapsed = matrix_multiplication(50)
        >>> size == 50
        True
    """
    start_time = time.time()

    matrix_a: List[List[float]] = [
        [random.random() for _ in range(size)] for _ in range(size)
    ]
    matrix_b: List[List[float]] = [
        [random.random() for _ in range(size)] for _ in range(size)
    ]

    result: List[List[float]] = [[0.0 for _ in range(size)] for _ in range(size)]
    for i in range(size):
        for j in range(size):
            for k in range(size):
                result[i][j] += matrix_a[i][k] * matrix_b[k][j]

    elapsed = time.time() - start_time
    return size, elapsed


class CPUTasks:
    """
    CPU 密集型任务集合

    所有任务都适合使用进程池执行，因为：
    1. 它们主要消耗 CPU 资源
    2. 进程池可以绕过 GIL，实现真正的多核并行
    """

    @staticmethod
    def fibonacci_task(n: int) -> Tuple[int, int]:
        """
        斐波那契计算任务

        Args:
            n: 要计算的斐波那契项索引

        Returns:
            (n, result) 元组
        """
        result = fibonacci(n)
        return n, result

    @staticmethod
    def prime_check_task(number: int) -> Tuple[int, bool]:
        """
        素数判断任务

        Args:
            number: 要判断的整数

        Returns:
            (number, is_prime) 元组
        """
        return is_prime(number)

    @staticmethod
    def prime_range_task(start: int, end: int) -> Tuple[int, int, int]:
        """
        范围素数统计任务

        Args:
            start: 起始值
            end: 结束值

        Returns:
            (start, end, count) 元组
        """
        return count_primes_in_range(start, end)

    @staticmethod
    def heavy_math_task(iterations: int) -> float:
        """
        大量数学计算任务

        Args:
            iterations: 迭代次数

        Returns:
            计算结果
        """
        return heavy_computation(iterations)

    @staticmethod
    def matrix_task(size: int) -> Tuple[int, float]:
        """
        矩阵乘法任务

        Args:
            size: 矩阵大小

        Returns:
            (size, elapsed_time) 元组
        """
        return matrix_multiplication(size)


def simulate_file_read(file_path: str, delay_ms: int = 100) -> Tuple[str, str]:
    """
    模拟文件读取操作

    使用 time.sleep() 模拟 IO 等待时间

    Args:
        file_path: 文件路径字符串
        delay_ms: 模拟的延迟时间（毫秒），默认为 100ms

    Returns:
        (file_path, content) 元组，content 为模拟的文件内容

    示例:
        >>> path, content = simulate_file_read("/data/test.txt", 50)
        >>> path == "/data/test.txt"
        True
    """
    delay = delay_ms / 1000.0
    time.sleep(delay)

    content = f"Content of file {file_path}: {random.randint(1000, 9999)}"
    return file_path, content


def simulate_file_write(
    file_path: str, content: str, delay_ms: int = 150
) -> Tuple[str, int]:
    """
    模拟文件写入操作

    Args:
        file_path: 文件路径字符串
        content: 要写入的内容
        delay_ms: 模拟的延迟时间（毫秒），默认为 150ms

    Returns:
        (file_path, bytes_written) 元组，bytes_written 为写入的字节数
    """
    delay = delay_ms / 1000.0
    time.sleep(delay)

    bytes_written = len(content.encode("utf-8"))
    return file_path, bytes_written


def simulate_network_request(
    url: str, delay_ms: int = 200
) -> Tuple[str, int, Dict[str, Any]]:
    """
    模拟网络请求操作

    返回随机的 HTTP 状态码（200, 201, 404, 500）

    Args:
        url: 请求的 URL
        delay_ms: 模拟的网络延迟（毫秒），默认为 200ms

    Returns:
        (url, status_code, response) 元组
        - status_code: HTTP 状态码
        - response: 响应字典，包含 url、status、data、latency_ms
    """
    delay = delay_ms / 1000.0
    time.sleep(delay)

    status_codes = [200, 200, 200, 201, 404, 500]
    status_code = random.choice(status_codes)

    response: Dict[str, Any] = {
        "url": url,
        "status": status_code,
        "data": {"result": random.randint(1, 100)},
        "latency_ms": delay_ms,
    }

    return url, status_code, response


def simulate_database_query(query: str, delay_ms: int = 300) -> Tuple[str, List[Dict[str, Any]]]:
    """
    模拟数据库查询操作

    Args:
        query: SQL 查询字符串
        delay_ms: 模拟的查询延迟（毫秒），默认为 300ms

    Returns:
        (query, results) 元组，results 为查询结果列表
    """
    delay = delay_ms / 1000.0
    time.sleep(delay)

    results: List[Dict[str, Any]] = [
        {"id": i, "value": random.random()}
        for i in range(random.randint(1, 10))
    ]

    return query, results


class IOTasks:
    """
    IO 密集型任务集合

    所有任务都适合使用线程池执行，因为：
    1. 它们主要等待 IO 操作完成
    2. 线程在 IO 等待时会让出 CPU
    3. 线程的开销比进程小
    """

    @staticmethod
    def read_file_task(file_path: str, delay_ms: int = 100) -> Tuple[str, str]:
        """
        文件读取任务

        Args:
            file_path: 文件路径
            delay_ms: 延迟时间（毫秒）

        Returns:
            (file_path, content) 元组
        """
        return simulate_file_read(file_path, delay_ms)

    @staticmethod
    def write_file_task(
        file_path: str, content: str, delay_ms: int = 150
    ) -> Tuple[str, int]:
        """
        文件写入任务

        Args:
            file_path: 文件路径
            content: 内容
            delay_ms: 延迟时间（毫秒）

        Returns:
            (file_path, bytes_written) 元组
        """
        return simulate_file_write(file_path, content, delay_ms)

    @staticmethod
    def http_request_task(url: str, delay_ms: int = 200) -> Tuple[str, int, Dict[str, Any]]:
        """
        HTTP 请求任务

        Args:
            url: 请求 URL
            delay_ms: 延迟时间（毫秒）

        Returns:
            (url, status_code, response) 元组
        """
        return simulate_network_request(url, delay_ms)

    @staticmethod
    def db_query_task(query: str, delay_ms: int = 300) -> Tuple[str, List[Dict[str, Any]]]:
        """
        数据库查询任务

        Args:
            query: 查询语句
            delay_ms: 延迟时间（毫秒）

        Returns:
            (query, results) 元组
        """
        return simulate_database_query(query, delay_ms)


async def async_file_read(file_path: str, delay_ms: int = 100) -> Tuple[str, str]:
    """
    异步模拟文件读取操作

    使用 asyncio.sleep() 而不是 time.sleep()，不阻塞事件循环

    Args:
        file_path: 文件路径
        delay_ms: 延迟时间（毫秒）

    Returns:
        (file_path, content) 元组
    """
    delay = delay_ms / 1000.0
    await asyncio.sleep(delay)

    content = f"Async content of {file_path}: {random.randint(1000, 9999)}"
    return file_path, content


async def async_file_write(
    file_path: str, content: str, delay_ms: int = 150
) -> Tuple[str, int]:
    """
    异步模拟文件写入操作

    Args:
        file_path: 文件路径
        content: 内容
        delay_ms: 延迟时间（毫秒）

    Returns:
        (file_path, bytes_written) 元组
    """
    delay = delay_ms / 1000.0
    await asyncio.sleep(delay)

    bytes_written = len(content.encode("utf-8"))
    return file_path, bytes_written


async def async_network_request(
    url: str, delay_ms: int = 200
) -> Tuple[str, int, Dict[str, Any]]:
    """
    异步模拟网络请求操作

    Args:
        url: 请求 URL
        delay_ms: 延迟时间（毫秒）

    Returns:
        (url, status_code, response) 元组
    """
    delay = delay_ms / 1000.0
    await asyncio.sleep(delay)

    status_codes = [200, 200, 200, 201, 404, 500]
    status_code = random.choice(status_codes)

    response: Dict[str, Any] = {
        "url": url,
        "status": status_code,
        "data": {"result": random.randint(1, 100)},
        "latency_ms": delay_ms,
    }

    return url, status_code, response


async def async_api_call(
    endpoint: str, params: Optional[Dict[str, Any]] = None, delay_ms: int = 150
) -> Dict[str, Any]:
    """
    异步模拟 API 调用

    这是高并发场景的典型用例，适合使用 asyncio。

    Args:
        endpoint: API 端点路径
        params: 查询参数字典
        delay_ms: 模拟延迟（毫秒）

    Returns:
        响应字典，包含 endpoint、params、success、timestamp
    """
    delay = delay_ms / 1000.0
    await asyncio.sleep(delay)

    result: Dict[str, Any] = {
        "endpoint": endpoint,
        "params": params or {},
        "success": random.random() > 0.1,
        "timestamp": time.time(),
    }

    return result


async def async_database_query(
    query: str, delay_ms: int = 250
) -> Tuple[str, List[Dict[str, Any]]]:
    """
    异步模拟数据库查询

    Args:
        query: 查询语句
        delay_ms: 延迟时间（毫秒）

    Returns:
        (query, results) 元组
    """
    delay = delay_ms / 1000.0
    await asyncio.sleep(delay)

    results: List[Dict[str, Any]] = [
        {"id": i, "value": random.random()}
        for i in range(random.randint(1, 20))
    ]

    return query, results


class AsyncIOTasks:
    """
    异步 IO 任务集合

    所有任务都适合使用 asyncio 执行，因为：
    1. 它们是高并发 IO 场景
    2. asyncio 的上下文切换开销比线程小
    3. 单线程即可支持数千个并发连接
    """

    @staticmethod
    async def read_file(file_path: str, delay_ms: int = 100) -> Tuple[str, str]:
        """
        异步文件读取

        Args:
            file_path: 文件路径
            delay_ms: 延迟时间（毫秒）

        Returns:
            (file_path, content) 元组
        """
        return await async_file_read(file_path, delay_ms)

    @staticmethod
    async def write_file(
        file_path: str, content: str, delay_ms: int = 150
    ) -> Tuple[str, int]:
        """
        异步文件写入

        Args:
            file_path: 文件路径
            content: 内容
            delay_ms: 延迟时间（毫秒）

        Returns:
            (file_path, bytes_written) 元组
        """
        return await async_file_write(file_path, content, delay_ms)

    @staticmethod
    async def http_request(
        url: str, delay_ms: int = 200
    ) -> Tuple[str, int, Dict[str, Any]]:
        """
        异步 HTTP 请求

        Args:
            url: 请求 URL
            delay_ms: 延迟时间（毫秒）

        Returns:
            (url, status_code, response) 元组
        """
        return await async_network_request(url, delay_ms)

    @staticmethod
    async def api_call(
        endpoint: str, params: Optional[Dict[str, Any]] = None, delay_ms: int = 150
    ) -> Dict[str, Any]:
        """
        异步 API 调用

        Args:
            endpoint: API 端点
            params: 查询参数
            delay_ms: 延迟时间（毫秒）

        Returns:
            响应字典
        """
        return await async_api_call(endpoint, params, delay_ms)

    @staticmethod
    async def db_query(
        query: str, delay_ms: int = 250
    ) -> Tuple[str, List[Dict[str, Any]]]:
        """
        异步数据库查询

        Args:
            query: 查询语句
            delay_ms: 延迟时间（毫秒）

        Returns:
            (query, results) 元组
        """
        return await async_database_query(query, delay_ms)


def generate_cpu_tasks(count: int = 10) -> List[Tuple[Callable[..., Any], Tuple[Any, ...], Dict[str, Any]]]:
    """
    生成指定数量的 CPU 密集型测试任务

    随机选择：斐波那契、素数判断、数学计算

    Args:
        count: 任务数量，默认为 10

    Returns:
        任务列表，每个元素为 (函数, 参数元组, 关键字参数字典)
    """
    tasks: List[Tuple[Callable[..., Any], Tuple[Any, ...], Dict[str, Any]]] = []
    for i in range(count):
        task_type = i % 3
        if task_type == 0:
            n = random.randint(30, 40)
            tasks.append((CPUTasks.fibonacci_task, (n,), {}))
        elif task_type == 1:
            num = random.randint(1000000, 10000000)
            tasks.append((CPUTasks.prime_check_task, (num,), {}))
        else:
            iterations = random.randint(500000, 2000000)
            tasks.append((CPUTasks.heavy_math_task, (iterations,), {}))
    return tasks


def generate_io_tasks(count: int = 20) -> List[Tuple[Callable[..., Any], Tuple[Any, ...], Dict[str, Any]]]:
    """
    生成指定数量的 IO 密集型测试任务

    随机选择：文件读、文件写、网络请求、数据库查询

    Args:
        count: 任务数量，默认为 20

    Returns:
        任务列表
    """
    tasks: List[Tuple[Callable[..., Any], Tuple[Any, ...], Dict[str, Any]]] = []
    for i in range(count):
        task_type = i % 4
        if task_type == 0:
            tasks.append(
                (
                    IOTasks.read_file_task,
                    (f"/data/file_{i}.txt", random.randint(50, 200)),
                    {},
                )
            )
        elif task_type == 1:
            tasks.append(
                (
                    IOTasks.write_file_task,
                    (f"/output/file_{i}.txt", f"Sample content {i}" * 10, random.randint(100, 300)),
                    {},
                )
            )
        elif task_type == 2:
            tasks.append(
                (
                    IOTasks.http_request_task,
                    (f"https://api.example.com/resource/{i}", random.randint(100, 500)),
                    {},
                )
            )
        else:
            tasks.append(
                (
                    IOTasks.db_query_task,
                    (f"SELECT * FROM table_{i}", random.randint(200, 600)),
                    {},
                )
            )
    return tasks


def generate_async_api_tasks(count: int = 50) -> List[Tuple[Callable[..., Any], Tuple[Any, ...], Dict[str, Any]]]:
    """
    生成指定数量的异步 API 调用任务

    Args:
        count: 任务数量，默认为 50

    Returns:
        任务列表
    """
    tasks: List[Tuple[Callable[..., Any], Tuple[Any, ...], Dict[str, Any]]] = []
    endpoints = [
        "/api/users",
        "/api/orders",
        "/api/products",
        "/api/inventory",
        "/api/reports",
    ]

    for i in range(count):
        endpoint = random.choice(endpoints)
        params: Dict[str, Any] = {"id": i, "page": random.randint(1, 10)}
        delay = random.randint(50, 300)

        tasks.append(
            (
                AsyncIOTasks.api_call,
                (endpoint, params, delay),
                {},
            )
        )

    return tasks
