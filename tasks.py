import asyncio
import math
import random
import time
from typing import Any, Callable, Dict, List, Tuple, Optional


def fibonacci(n: int) -> int:
    if n <= 1:
        return n
    a, b = 0, 1
    for _ in range(2, n + 1):
        a, b = b, a + b
    return b


def fibonacci_recursive(n: int) -> int:
    if n <= 1:
        return n
    return fibonacci_recursive(n - 1) + fibonacci_recursive(n - 2)


def is_prime(n: int) -> Tuple[int, bool]:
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
    count = 0
    for n in range(start, end):
        _, is_p = is_prime(n)
        if is_p:
            count += 1
    return start, end, count


def heavy_computation(iterations: int = 1000000) -> float:
    result = 0.0
    for i in range(iterations):
        result += math.sin(i) * math.cos(i) * math.sqrt(i + 1)
    return result


def matrix_multiplication(size: int = 100) -> Tuple[int, float]:
    start_time = time.time()
    
    matrix_a = [[random.random() for _ in range(size)] for _ in range(size)]
    matrix_b = [[random.random() for _ in range(size)] for _ in range(size)]
    
    result = [[0.0 for _ in range(size)] for _ in range(size)]
    for i in range(size):
        for j in range(size):
            for k in range(size):
                result[i][j] += matrix_a[i][k] * matrix_b[k][j]
    
    elapsed = time.time() - start_time
    return size, elapsed


class CPUTasks:
    @staticmethod
    def fibonacci_task(n: int) -> Tuple[int, int]:
        result = fibonacci(n)
        return n, result
    
    @staticmethod
    def prime_check_task(number: int) -> Tuple[int, bool]:
        return is_prime(number)
    
    @staticmethod
    def prime_range_task(start: int, end: int) -> Tuple[int, int, int]:
        return count_primes_in_range(start, end)
    
    @staticmethod
    def heavy_math_task(iterations: int) -> float:
        return heavy_computation(iterations)
    
    @staticmethod
    def matrix_task(size: int) -> Tuple[int, float]:
        return matrix_multiplication(size)


def simulate_file_read(file_path: str, delay_ms: int = 100) -> Tuple[str, str]:
    delay = delay_ms / 1000.0
    time.sleep(delay)
    
    content = f"Content of file {file_path}: {random.randint(1000, 9999)}"
    return file_path, content


def simulate_file_write(file_path: str, content: str, delay_ms: int = 150) -> Tuple[str, int]:
    delay = delay_ms / 1000.0
    time.sleep(delay)
    
    bytes_written = len(content.encode('utf-8'))
    return file_path, bytes_written


def simulate_network_request(url: str, delay_ms: int = 200) -> Tuple[str, int, Dict]:
    delay = delay_ms / 1000.0
    time.sleep(delay)
    
    status_codes = [200, 200, 200, 201, 404, 500]
    status_code = random.choice(status_codes)
    
    response = {
        "url": url,
        "status": status_code,
        "data": {"result": random.randint(1, 100)},
        "latency_ms": delay_ms
    }
    
    return url, status_code, response


def simulate_database_query(query: str, delay_ms: int = 300) -> Tuple[str, List]:
    delay = delay_ms / 1000.0
    time.sleep(delay)
    
    results = [
        {"id": i, "value": random.random()}
        for i in range(random.randint(1, 10))
    ]
    
    return query, results


class IOTasks:
    @staticmethod
    def read_file_task(file_path: str, delay_ms: int = 100) -> Tuple[str, str]:
        return simulate_file_read(file_path, delay_ms)
    
    @staticmethod
    def write_file_task(file_path: str, content: str, delay_ms: int = 150) -> Tuple[str, int]:
        return simulate_file_write(file_path, content, delay_ms)
    
    @staticmethod
    def http_request_task(url: str, delay_ms: int = 200) -> Tuple[str, int, Dict]:
        return simulate_network_request(url, delay_ms)
    
    @staticmethod
    def db_query_task(query: str, delay_ms: int = 300) -> Tuple[str, List]:
        return simulate_database_query(query, delay_ms)


async def async_file_read(file_path: str, delay_ms: int = 100) -> Tuple[str, str]:
    delay = delay_ms / 1000.0
    await asyncio.sleep(delay)
    
    content = f"Async content of {file_path}: {random.randint(1000, 9999)}"
    return file_path, content


async def async_file_write(file_path: str, content: str, delay_ms: int = 150) -> Tuple[str, int]:
    delay = delay_ms / 1000.0
    await asyncio.sleep(delay)
    
    bytes_written = len(content.encode('utf-8'))
    return file_path, bytes_written


async def async_network_request(url: str, delay_ms: int = 200) -> Tuple[str, int, Dict]:
    delay = delay_ms / 1000.0
    await asyncio.sleep(delay)
    
    status_codes = [200, 200, 200, 201, 404, 500]
    status_code = random.choice(status_codes)
    
    response = {
        "url": url,
        "status": status_code,
        "data": {"result": random.randint(1, 100)},
        "latency_ms": delay_ms
    }
    
    return url, status_code, response


async def async_api_call(endpoint: str, params: Optional[Dict] = None, delay_ms: int = 150) -> Dict:
    delay = delay_ms / 1000.0
    await asyncio.sleep(delay)
    
    result = {
        "endpoint": endpoint,
        "params": params or {},
        "success": random.random() > 0.1,
        "timestamp": time.time()
    }
    
    return result


async def async_database_query(query: str, delay_ms: int = 250) -> Tuple[str, List]:
    delay = delay_ms / 1000.0
    await asyncio.sleep(delay)
    
    results = [
        {"id": i, "value": random.random()}
        for i in range(random.randint(1, 20))
    ]
    
    return query, results


class AsyncIOTasks:
    @staticmethod
    async def read_file(file_path: str, delay_ms: int = 100) -> Tuple[str, str]:
        return await async_file_read(file_path, delay_ms)
    
    @staticmethod
    async def write_file(file_path: str, content: str, delay_ms: int = 150) -> Tuple[str, int]:
        return await async_file_write(file_path, content, delay_ms)
    
    @staticmethod
    async def http_request(url: str, delay_ms: int = 200) -> Tuple[str, int, Dict]:
        return await async_network_request(url, delay_ms)
    
    @staticmethod
    async def api_call(endpoint: str, params: Optional[Dict] = None, delay_ms: int = 150) -> Dict:
        return await async_api_call(endpoint, params, delay_ms)
    
    @staticmethod
    async def db_query(query: str, delay_ms: int = 250) -> Tuple[str, List]:
        return await async_database_query(query, delay_ms)


def generate_cpu_tasks(count: int = 10) -> List[Tuple[Callable, Tuple, Dict]]:
    tasks = []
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


def generate_io_tasks(count: int = 20) -> List[Tuple[Callable, Tuple, Dict]]:
    tasks = []
    for i in range(count):
        task_type = i % 4
        if task_type == 0:
            tasks.append((
                IOTasks.read_file_task,
                (f"/data/file_{i}.txt", random.randint(50, 200)),
                {}
            ))
        elif task_type == 1:
            tasks.append((
                IOTasks.write_file_task,
                (f"/output/file_{i}.txt", f"Sample content {i}" * 10, random.randint(100, 300)),
                {}
            ))
        elif task_type == 2:
            tasks.append((
                IOTasks.http_request_task,
                (f"https://api.example.com/resource/{i}", random.randint(100, 500)),
                {}
            ))
        else:
            tasks.append((
                IOTasks.db_query_task,
                (f"SELECT * FROM table_{i}", random.randint(200, 600)),
                {}
            ))
    return tasks


def generate_async_api_tasks(count: int = 50) -> List[Tuple[Callable, Tuple, Dict]]:
    tasks = []
    endpoints = [
        "/api/users",
        "/api/orders",
        "/api/products",
        "/api/inventory",
        "/api/reports"
    ]
    
    for i in range(count):
        endpoint = random.choice(endpoints)
        params = {"id": i, "page": random.randint(1, 10)}
        delay = random.randint(50, 300)
        
        tasks.append((
            AsyncIOTasks.api_call,
            (endpoint, params, delay),
            {}
        ))
    
    return tasks
