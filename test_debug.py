import traceback

try:
    import schedule
    print('Import successful')
    
    def error_job():
        raise ValueError("Test exception")
    
    # 统计异常次数
    exception_count = 0
    
    def exception_callback(job, exception, stack_trace):
        nonlocal exception_count
        exception_count += 1
        print(f"Exception callback triggered: {type(exception).__name__}: {exception}")
        if stack_trace:
            print(f"Stack trace: {stack_trace}")
    
    # 设置全局异常回调
    schedule.default_scheduler.set_exception_callback(exception_callback)
    
    # 安排错误任务
    job = schedule.every(0.1).seconds.do(error_job)
    print('Job scheduled')
    
    # 运行3次
    import time
    for _ in range(3):
        schedule.run_pending()
        time.sleep(0.15)
    
    schedule.cancel_job(job)
    
    print(f"Test completed. Exception count: {exception_count}")
    assert exception_count >= 3, f"Expected at least 3 exceptions, got {exception_count}"
    print("✓ Test passed")
    
except Exception as e:
    print(f"Error: {type(e).__name__}: {e}")
    print("Stack trace:")
    traceback.print_exc()