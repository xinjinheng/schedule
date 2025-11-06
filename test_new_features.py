"""Test file for new features."""

import time
import schedule
from datetime import datetime


# Test 1: Distributed Scheduling
def test_distributed_scheduling():
    print("\n=== Testing Distributed Scheduling ===")
    
    # Create a coordinator
    coordinator = schedule.Coordinator()
    
    # Create nodes
    node1 = schedule.Node("node-1", "127.0.0.1", 5000)
    node2 = schedule.Node("node-2", "127.0.0.1", 5001)
    
    # Register nodes
    coordinator.register_node(node1)
    coordinator.register_node(node2)
    
    # Create a task
    def sample_task():
        print("Sample task executed")
        return {"result": "success"}
    
    task = schedule.Task(
        task_id="task-1",
        task_func=sample_task,
        priority=1,
        resource_requirements={"cpu": 0.5, "memory": 100},
        interval=1
    )
    
    # Add task to coordinator
    coordinator.add_task(task)
    
    print(f"Coordinator nodes: {[node.node_id for node in coordinator.nodes.values()]}")
    print(f"Coordinator tasks: {[task.task_id for task in coordinator.task_queue]}")
    
    # Test node selection
    selected_node = coordinator._select_node(task)
    if selected_node:
        print(f"Selected node for task: {selected_node.node_id}")
    
    print("✓ Distributed scheduling test completed")


# Test 2: Hybrid Scheduling
def test_hybrid_scheduling():
    print("\n=== Testing Hybrid Scheduling ===")
    
    # Create time window (weekdays 9:00-18:00)
    time_window = schedule.TimeWindow(
        window_id="work-hours",
        cron_expr="0 9-18 * * 1-5",
        timezone="Asia/Shanghai"
    )
    
    # Create event trigger (API response > 100)
    def api_event_listener():
        return 150  # Simulate API response > 100
    
    event_trigger = schedule.EventTrigger(
        trigger_id="api-threshold",
        event_type="api",
        condition_func=lambda value: value > 100,
        listener_func=api_event_listener
    )
    
    # Create rule engine
    rule_engine = schedule.RuleEngine()
    
    # Add rule (time window AND event trigger)
    def hybrid_task():
        print("Hybrid task executed")
    
    rule_engine.add_rule(
        rule_id="hybrid-rule",
        time_window=time_window,
        event_triggers=[event_trigger],
        action_func=hybrid_task,
        logic_operator="AND"
    )
    
    print(f"Rule engine rules: {list(rule_engine.rules.keys())}")
    
    # Test rule evaluation
    is_active = rule_engine.evaluate_rules()
    print(f"Rule evaluation result: {is_active}")
    
    print("✓ Hybrid scheduling test completed")


# Test 3: Task Lifecycle Management
def test_task_lifecycle():
    print("\n=== Testing Task Lifecycle Management ===")
    
    # Create a managed task
    def lifecycle_task():
        print("Lifecycle task executed")
        return {"data": "test"}
    
    managed_task = schedule.ManagedTask(
        task_id="lifecycle-task-1",
        task_func=lifecycle_task,
        max_retries=3,
        retry_interval=0.5
    )
    
    print(f"Initial task state: {managed_task.state}")
    
    # Test task execution
    result = managed_task.run()
    print(f"Task execution result: {result}")
    print(f"Task state after execution: {managed_task.state}")
    
    # Test task pause
    managed_task.pause()
    print(f"Task state after pause: {managed_task.state}")
    
    # Test task resume
    managed_task.resume()
    print(f"Task state after resume: {managed_task.state}")
    
    print("✓ Task lifecycle test completed")


# Test 4: Timezone and Calendar Support
def test_timezone_calendar():
    print("\n=== Testing Timezone and Calendar Support ===")
    
    # Create holiday system
    holiday_system = schedule.HolidaySystem()
    
    # Add holidays
    holiday1 = schedule.Holiday(
        holiday_id="new-year",
        name="New Year's Day",
        date=datetime(2023, 1, 1),
        holiday_type="national",
        calendar_system=schedule.CalendarSystem.GREGORIAN
    )
    
    holiday2 = schedule.Holiday(
        holiday_id="spring-festival",
        name="Spring Festival",
        date=datetime(2023, 1, 22),
        holiday_type="national",
        calendar_system=schedule.CalendarSystem.GREGORIAN
    )
    
    holiday_system.add_holiday(holiday1, "china")
    holiday_system.add_holiday(holiday2, "china")
    
    # Create timezone manager
    timezone_manager = schedule.TimezoneManager()
    
    # Test timezone conversion
    dt_utc = datetime.utcnow()
    dt_shanghai = timezone_manager.convert_timezone(dt_utc, "Asia/Shanghai")
    dt_newyork = timezone_manager.convert_timezone(dt_utc, "America/New_York")
    
    print(f"Current UTC time: {dt_utc}")
    print(f"Current Shanghai time: {dt_shanghai}")
    print(f"Current New York time: {dt_newyork}")
    
    # Test holiday check
    is_holiday = holiday_system.is_holiday(datetime(2023, 1, 1), "china")
    print(f"2023-01-01 is holiday in China: {is_holiday}")
    
    print("✓ Timezone and calendar test completed")


# Test 5: Workflow Engine
def test_workflow_engine():
    print("\n=== Testing Workflow Engine ===")
    
    # Create workflow
    workflow = schedule.Workflow("workflow-1", "1.0")
    
    # Create tasks
    def task1(context, **kwargs):
        print("Task 1 executed")
        return {"result1": 100}
    
    def task2(context, **kwargs):
        print("Task 2 executed")
        return {"result2": context["result1"] * 2}
    
    def task3(context, **kwargs):
        print("Task 3 executed")
        return {"result3": context["result2"] + 50}
    
    # Create nodes
    node1 = schedule.Node("node-1", schedule.NodeType.TASK, job_func=task1)
    node2 = schedule.Node("node-2", schedule.NodeType.TASK, job_func=task2, dependencies=["node-1"])
    node3 = schedule.Node("node-3", schedule.NodeType.TASK, job_func=task3, dependencies=["node-2"])
    
    # Add nodes to workflow
    workflow.add_node(node1)
    workflow.add_node(node2)
    workflow.add_node(node3)
    
    # Check for cycles
    has_cycle = workflow.has_cycle()
    print(f"Workflow has cycle: {has_cycle}")
    
    # Get topological order
    topo_order = workflow.topological_sort()
    print(f"Topological order: {topo_order}")
    
    # Create workflow engine
    engine = schedule.WorkflowEngine(max_workers=5)
    
    # Execute workflow
    context = {"initial_data": "test"}
    success = engine.execute_workflow(workflow, context)
    print(f"Workflow execution started: {success}")
    
    # Wait for execution to complete
    time.sleep(1)
    
    # Get workflow status
    status = engine.get_workflow_status(workflow.workflow_id)
    print(f"Workflow status: {status}")
    
    print("✓ Workflow engine test completed")


if __name__ == "__main__":
    print("Running tests for new features...")
    
    test_distributed_scheduling()
    test_hybrid_scheduling()
    test_task_lifecycle()
    test_timezone_calendar()
    test_workflow_engine()
    
    print("\n=== All tests completed ===")
