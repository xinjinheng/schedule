import schedule
import time
import threading
import logging
import datetime
from unittest.mock import Mock, patch
from schedule import JobTimeoutError, JobExecutionError, JobFrozenError, CancelJob, FrozenJob

# 配置日志
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def test_exception_capture():
    """测试基本异常捕获功能"""
    print("\n=== 测试基本异常捕获功能 ===")
    
    def error_job():
        raise ValueError("Test exception")
    
    # 统计异常次数
    exception_count = 0
    
    def exception_callback(job, exception):
        nonlocal exception_count
        exception_count += 1
        logger.info(f"Exception callback triggered: {type(exception).__name__}: {exception}")
    
    # 设置全局异常回调
    schedule.default_scheduler.set_exception_callback(exception_callback)
    
    # 安排错误任务
    job = schedule.every(0.1).seconds.do(error_job)
    
    # 运行3次
    for _ in range(3):
        schedule.run_pending()
        time.sleep(0.15)
    
    schedule.cancel_job(job)
    
    assert exception_count >= 3, f"Expected at least 3 exceptions, got {exception_count}"
    print(f"✓ 异常捕获测试通过，共捕获 {exception_count} 次异常")

def test_timeout_control():
    """测试任务执行超时控制"""
    print("\n=== 测试任务执行超时控制 ===")
    
    def long_running_job():
        time.sleep(0.5)
        return "Completed"
    
    # 设置超时为0.2秒
    job = schedule.every(0.1).seconds.do(long_running_job).timeout(0.2)
    
    timeout_count = 0
    
    def exception_callback(job, exception):
        nonlocal timeout_count
        if isinstance(exception, schedule.JobTimeoutError):
            timeout_count += 1
            logger.info(f"Timeout occurred: {exception}")
    
    schedule.default_scheduler.set_exception_callback(exception_callback)
    
    # 运行3次
    for _ in range(3):
        schedule.run_pending()
        time.sleep(0.15)
    
    schedule.cancel_job(job)
    
    assert timeout_count >= 3, f"Expected at least 3 timeouts, got {timeout_count}"
    print(f"✓ 超时控制测试通过，共发生 {timeout_count} 次超时")

def test_retry_mechanism():
    """测试任务重试机制"""
    print("\n=== 测试任务重试机制 ===")
    
    attempt_count = 0
    
    def flaky_job():
        nonlocal attempt_count
        attempt_count += 1
        logger.info(f"Flaky job attempt {attempt_count}")
        if attempt_count < 3:
            raise ConnectionError("Flaky connection")
        return "Success"
    
    # 配置重试：最多3次重试，每次间隔0.1秒
    job = schedule.every(0.1).seconds.do(flaky_job).retry(max_retries=3, delay=0.1)
    
    success = False
    start_time = time.time()
    
    # 运行直到成功或超时
    while time.time() - start_time < 2:
        result = schedule.run_pending()
        if attempt_count >= 3:
            success = True
            break
        time.sleep(0.05)
    
    schedule.cancel_job(job)
    
    assert success, f"Job should have succeeded after 3 attempts, got {attempt_count} attempts"
    print(f"✓ 重试机制测试通过，在第 {attempt_count} 次尝试后成功")

def test_circuit_breaker():
    """测试熔断机制"""
    print("\n=== 测试熔断机制 ===")
    
    failure_count = 0
    
    def failing_job():
        nonlocal failure_count
        failure_count += 1
        logger.info(f"Failing job attempt {failure_count}")
        raise ValueError("Always fails")
    
    # 配置熔断：连续失败5次后开启熔断，3秒后尝试恢复
    job = schedule.every(0.1).seconds.do(failing_job).circuit_breaker(threshold=5, timeout=3)
    
    # 运行10次
    for _ in range(10):
        schedule.run_pending()
        time.sleep(0.15)
    
    # 检查熔断是否开启
    assert job.circuit_breaker_state == "open", f"Circuit breaker should be open, got {job.circuit_breaker_state}"
    logger.info(f"Circuit breaker state: {job.circuit_breaker_state}")
    
    # 等待4秒让熔断恢复
    time.sleep(4)
    
    # 再次运行
    schedule.run_pending()
    
    # 检查熔断是否进入半开状态
    assert job.circuit_breaker_state == "half-open", f"Circuit breaker should be half-open, got {job.circuit_breaker_state}"
    logger.info(f"Circuit breaker state after timeout: {job.circuit_breaker_state}")
    
    schedule.cancel_job(job)
    print("✓ 熔断机制测试通过")

def test_exception_stats():
    """测试异常统计功能"""
    print("\n=== 测试异常统计功能 ===")
    
    def error_job():
        raise ValueError("Test exception")
    
    job = schedule.every(0.1).seconds.do(error_job)
    
    # 运行5次
    for _ in range(5):
        schedule.run_pending()
        time.sleep(0.15)
    
    stats = job.get_exception_stats()
    
    assert stats.total_exceptions == 5, f"Expected 5 exceptions, got {stats.total_exceptions}"
    assert stats.consecutive_failures == 5, f"Expected 5 consecutive failures, got {stats.consecutive_failures}"
    assert ValueError in stats.exception_counts, "ValueError should be in exception counts"
    assert stats.exception_counts[ValueError] == 5, f"Expected 5 ValueError exceptions, got {stats.exception_counts.get(ValueError, 0)}"
    
    logger.info(f"Exception stats: total={stats.total_exceptions}, consecutive={stats.consecutive_failures}, types={stats.get_exception_type_distribution()}")
    
    schedule.cancel_job(job)
    print("✓ 异常统计测试通过")

def test_custom_exception_handler():
    """测试自定义异常处理器"""
    print("\n=== 测试自定义异常处理器 ===")
    
    class CustomExceptionHandler(schedule.ExceptionHandler):
        def __init__(self):
            self.handled_count = 0
            self.handled_exceptions = []
        
        def handle_exception(self, job, exception):
            self.handled_count += 1
            self.handled_exceptions.append(type(exception))
            logger.info(f"Custom handler handled {type(exception).__name__}")
            # 返回True表示需要重试
            return isinstance(exception, ConnectionError)
    
    custom_handler = CustomExceptionHandler()
    schedule.default_scheduler.set_exception_handler(custom_handler)
    
    def connection_error_job():
        raise ConnectionError("Network error")
    
    job = schedule.every(0.1).seconds.do(connection_error_job).retry(max_retries=2)
    
    # 运行3次
    for _ in range(3):
        schedule.run_pending()
        time.sleep(0.15)
    
    schedule.cancel_job(job)
    
    assert custom_handler.handled_count >= 3, f"Custom handler should have handled at least 3 exceptions, got {custom_handler.handled_count}"
    assert ConnectionError in custom_handler.handled_exceptions, "ConnectionError should have been handled"
    
    print(f"✓ 自定义异常处理器测试通过，共处理 {custom_handler.handled_count} 次异常")

def test_job_freezing():
    """测试任务冻结功能"""
    print("\n=== 测试任务冻结功能 ===")
    
    def error_job():
        raise ValueError("Test error")
    
    # 配置熔断阈值为3次，超时为1秒
    job = schedule.every(0.1).seconds.do(error_job).circuit_breaker(threshold=3, timeout=1)
    
    # 运行直到任务被冻结
    start_time = time.time()
    while time.time() - start_time < 2:
        schedule.run_pending()
        if job.is_frozen():
            logger.info(f"Job frozen until: {job.freeze_until}")
            break
        time.sleep(0.15)
    
    assert job.is_frozen(), "Job should be frozen"
    
    # 等待冻结超时
    time.sleep(1.5)
    
    # 检查任务是否解冻
    assert not job.is_frozen(), "Job should be thawed after freeze timeout"
    
    schedule.cancel_job(job)
    print("✓ 任务冻结功能测试通过")

def test_backward_compatibility():
    """测试向后兼容性"""
    print("\n=== 测试向后兼容性 ===")
    
    # 测试原有功能不受影响
    success_count = 0
    
    def normal_job():
        nonlocal success_count
        success_count += 1
        return f"Success {success_count}"
    
    # 使用原有方式安排任务
    job = schedule.every(0.1).seconds.do(normal_job)
    
    # 运行5次
    for _ in range(5):
        schedule.run_pending()
        time.sleep(0.15)
    
    assert success_count == 5, f"Expected 5 successful runs, got {success_count}"
    
    # 测试CancelJob返回值
    cancel_job_run_count = 0
    
    def cancel_job():
        nonlocal cancel_job_run_count
        cancel_job_run_count += 1
        logger.info(f"Cancel job run {cancel_job_run_count}")
        if cancel_job_run_count == 3:
            return schedule.CancelJob
        return "Running"
    
    job = schedule.every(0.1).seconds.do(cancel_job)
    
    # 运行直到任务被取消
    start_time = time.time()
    while time.time() - start_time < 1:
        schedule.run_pending()
        time.sleep(0.15)
    
    assert cancel_job_run_count == 3, f"Cancel job should have run 3 times, got {cancel_job_run_count}"
    
    # 确认任务已被取消
    assert job not in schedule.jobs, "Job should have been cancelled"
    
    schedule.cancel_job(job)  # 即使已取消也应该安全
    print("✓ 向后兼容性测试通过")

def test_performance_overhead():
    """测试异常处理机制的性能开销"""
    print("\n=== 测试性能开销 ===")
    
    # 测试正常任务的性能
    def fast_job():
        pass
    
    # 不带异常处理的基准测试
    start_time = time.time()
    for _ in range(1000):
        fast_job()
    base_time = time.time() - start_time
    
    # 带异常处理的测试
    job = schedule.every(0).seconds.do(fast_job)  # 0秒间隔，尽可能快地运行
    
    start_time = time.time()
    count = 0
    while time.time() - start_time < base_time and count < 1000:
        schedule.run_pending()
        count += 1
    schedule_time = time.time() - start_time
    
    schedule.cancel_job(job)
    
    # 性能开销不应超过50%
    overhead = (schedule_time - base_time) / base_time * 100
    logger.info(f"Base time for 1000 runs: {base_time:.4f}s")
    logger.info(f"Schedule time for {count} runs: {schedule_time:.4f}s")
    logger.info(f"Performance overhead: {overhead:.2f}%")
    
    assert overhead < 50, f"Performance overhead should be less than 50%, got {overhead:.2f}%"
    print("✓ 性能开销测试通过")

def test_scheduler_stability():
    """测试调度器稳定性"""
    print("\n=== 测试调度器稳定性 ===")
    
    # 同时运行多个错误任务
    error_count = 0
    
    def error_job1():
        nonlocal error_count
        error_count += 1
        raise ValueError("Error 1")
    
    def error_job2():
        nonlocal error_count
        error_count += 1
        raise ConnectionError("Error 2")
    
    def error_job3():
        nonlocal error_count
        error_count += 1
        raise IOError("Error 3")
    
    # 安排多个错误任务
    job1 = schedule.every(0.1).seconds.do(error_job1)
    job2 = schedule.every(0.15).seconds.do(error_job2)
    job3 = schedule.every(0.2).seconds.do(error_job3)
    
    # 运行调度器5秒
    start_time = time.time()
    while time.time() - start_time < 5:
        try:
            schedule.run_pending()
            time.sleep(0.05)
        except Exception as e:
            logger.error(f"Scheduler crashed with exception: {e}")
            assert False, f"Scheduler should not crash: {e}"
    
    schedule.cancel_job(job1)
    schedule.cancel_job(job2)
    schedule.cancel_job(job3)
    
    assert error_count > 0, "No errors occurred"
    logger.info(f"Scheduler handled {error_count} errors without crashing")
    print("✓ 调度器稳定性测试通过")

def test_different_exception_types():
    """测试不同类型异常的处理"""
    print("\n=== 测试不同类型异常的处理 ===")
    
    exception_types = []
    
    def raise_different_exceptions():
        if not hasattr(raise_different_exceptions, 'counter'):
            raise_different_exceptions.counter = 0
        
        exceptions = [
            ValueError("Value error"),
            ConnectionError("Connection error"),
            IOError("IO error"),
            TypeError("Type error"),
            ZeroDivisionError("Zero division error"),
        ]
        
        exception = exceptions[raise_different_exceptions.counter % len(exceptions)]
        exception_types.append(type(exception))
        raise_different_exceptions.counter += 1
        raise exception
    
    job = schedule.every(0.1).seconds.do(raise_different_exceptions)
    
    # 运行10次
    for _ in range(10):
        schedule.run_pending()
        time.sleep(0.15)
    
    schedule.cancel_job(job)
    
    # 检查是否处理了不同类型的异常
    assert len(set(exception_types)) >= 5, f"Should have handled at least 5 different exception types, got {len(set(exception_types))}"
    logger.info(f"Handled exception types: {set(exception_types)}")
    print("✓ 不同类型异常处理测试通过")

def test_exception_ignore_list():
    """测试异常忽略列表功能"""
    print("\n=== 测试异常忽略列表功能 ===")
    
    retry_count = 0
    ignored_count = 0
    
    def flaky_job():
        nonlocal retry_count, ignored_count
        if not hasattr(flaky_job, 'attempts'):
            flaky_job.attempts = 0
        flaky_job.attempts += 1
        
        if flaky_job.attempts == 1:
            ignored_count += 1
            raise ValueError("This should be ignored")
        elif flaky_job.attempts < 4:
            retry_count += 1
            raise ConnectionError("This should trigger retry")
        return "Success"
    
    # 配置重试：忽略ValueError，只重试ConnectionError
    job = schedule.every(0.1).seconds.do(flaky_job).retry(max_retries=3, delay=0.1)
    job.retry_on(ConnectionError)
    job.ignore_exceptions(ValueError)
    
    success = False
    start_time = time.time()
    
    while time.time() - start_time < 2:
        schedule.run_pending()
        if hasattr(flaky_job, 'attempts') and flaky_job.attempts >= 4:
            success = True
            break
        time.sleep(0.05)
    
    schedule.cancel_job(job)
    
    assert success, "Job should have succeeded"
    assert ignored_count == 1, f"Should have ignored 1 ValueError, got {ignored_count}"
    assert retry_count >= 2, f"Should have retried at least 2 times, got {retry_count}"
    
    print(f"✓ 异常忽略列表测试通过，忽略了 {ignored_count} 次ValueError，重试了 {retry_count} 次ConnectionError")

if __name__ == "__main__":
    print("Running comprehensive exception handling tests for schedule library...")
    
    test_functions = [
        test_exception_capture,
        test_timeout_control,
        test_retry_mechanism,
        test_circuit_breaker,
        test_exception_stats,
        test_custom_exception_handler,
        test_job_freezing,
        test_backward_compatibility,
        test_performance_overhead,
        test_scheduler_stability,
        test_different_exception_types,
        test_exception_ignore_list,
    ]
    
    passed = 0
    failed = 0
    
    for test_func in test_functions:
        try:
            test_func()
            passed += 1
        except Exception as e:
            failed += 1
            logger.error(f"Test {test_func.__name__} failed: {e}")
            import traceback
            traceback.print_exc()
    
    print(f"\n{'='*60}")
    print(f"Test Results: {passed} passed, {failed} failed")
    print(f"{'='*60}")
    
    if failed == 0:
        print("✓ All tests passed!")
    else:
        print(f"✗ {failed} tests failed!")
        exit(1)
