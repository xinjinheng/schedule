# 简单的测试脚本，用于检查schedule模块的基本功能
import sys
import os

# 添加当前目录到Python路径
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

try:
    # 尝试导入schedule模块
    import schedule
    print("✓ Schedule模块导入成功")
    
    # 测试基本功能
    def test_job():
        print("✓ 测试任务执行成功")
    
    # 测试every()函数
    job = schedule.every(1).second.do(test_job)
    print("✓ every()函数工作正常")
    
    # 测试run_pending()
    schedule.run_pending()
    print("✓ run_pending()函数工作正常")
    
    # 测试cancel_job()
    schedule.cancel_job(job)
    print("✓ cancel_job()函数工作正常")
    
    print("\n✅ 所有基本测试都通过了！")
    
except Exception as e:
    print(f"✗ 测试失败: {e}")
    import traceback
    traceback.print_exc()