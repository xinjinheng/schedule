import schedule
import time

print("Testing basic schedule functionality...")

# 测试1: 简单的任务执行
def simple_job():
    print("Simple job executed")

print("1. Testing simple job execution...")
job = schedule.every(1).second.do(simple_job)
job.run()  # 直接运行任务

# 测试2: 异常处理
def error_job():
    print("Error job executed")
    raise ValueError("Test exception")

print("\n2. Testing exception handling...")
error_job_instance = schedule.every(1).second.do(error_job)

try:
    error_job_instance.run()
except Exception as e:
    print(f"Caught expected exception: {type(e).__name__}: {e}")

print("\nBasic tests completed!")