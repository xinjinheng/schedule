import schedule
import time

print('Import successful')

def job():
    print('Job ran')

# 安排一个任务
job = schedule.every(1).second.do(job)
print('Job scheduled')

# 运行一次
schedule.run_pending()
print('Run pending called')

# 等待一下
print('Waiting for 1 second...')
time.sleep(1)

# 再运行一次
schedule.run_pending()
print('Run pending called again')

print('Test completed')