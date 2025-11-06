"""Task lifecycle management and intelligent fault tolerance system."""

import datetime
import json
import logging
import threading
import time
from typing import Dict, List, Optional, Set, Callable, Any, Union

logger = logging.getLogger("schedule.lifecycle")


class TaskState:
    """Task states."""
    CREATED = "created"
    SCHEDULED = "scheduled"
    RUNNING = "running"
    PAUSED = "paused"
    COMPLETED = "completed"
    FAILED = "failed"
    RETRYING = "retrying"
    TERMINATED = "terminated"
    ARCHIVED = "archived"


class TaskStateMachine:
    """Task state machine that manages state transitions."""
    
    TRANSITIONS = {
        TaskState.CREATED: [TaskState.SCHEDULED, TaskState.TERMINATED],
        TaskState.SCHEDULED: [TaskState.RUNNING, TaskState.TERMINATED],
        TaskState.RUNNING: [TaskState.PAUSED, TaskState.COMPLETED, TaskState.FAILED, TaskState.TERMINATED],
        TaskState.PAUSED: [TaskState.RUNNING, TaskState.TERMINATED],
        TaskState.FAILED: [TaskState.RETRYING, TaskState.TERMINATED, TaskState.ARCHIVED],
        TaskState.RETRYING: [TaskState.RUNNING, TaskState.TERMINATED],
        TaskState.COMPLETED: [TaskState.ARCHIVED],
        TaskState.TERMINATED: [TaskState.ARCHIVED]
    }
    
    @staticmethod
    def can_transition(current_state: str, new_state: str) -> bool:
        """Check if a state transition is allowed."""
        return new_state in TaskStateMachine.TRANSITIONS.get(current_state, [])
    
    @staticmethod
    def transition(task: "ManagedTask", new_state: str) -> bool:
        """Perform a state transition."""
        if TaskStateMachine.can_transition(task.state, new_state):
            old_state = task.state
            task.state = new_state
            task.last_state_change = datetime.datetime.now()
            logger.info(f"Task {task.task_id} transitioned: {old_state} -> {new_state}")
            return True
        logger.error(f"Invalid state transition for task {task.task_id}: {task.state} -> {new_state}")
        return False


class TaskSnapshot:
    """Represents a snapshot of a task's context."""
    
    def __init__(self, task_id: str, state: str, context: Dict[str, Any], timestamp: Optional[datetime.datetime] = None):
        self.task_id = task_id
        self.state = state
        self.context = context
        self.timestamp = timestamp or datetime.datetime.now()
        self.snapshot_id = f"{task_id}_{self.timestamp.strftime('%Y%m%d%H%M%S%f')}"
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert snapshot to dictionary."""
        return {
            "snapshot_id": self.snapshot_id,
            "task_id": self.task_id,
            "state": self.state,
            "context": self.context,
            "timestamp": self.timestamp.isoformat()
        }
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "TaskSnapshot":
        """Create snapshot from dictionary."""
        return cls(
            task_id=data["task_id"],
            state=data["state"],
            context=data["context"],
            timestamp=datetime.datetime.fromisoformat(data["timestamp"])
        )


class AnomalyDetector:
    """Anomaly detection based on simple statistics."""
    
    def __init__(self):
        self.is_trained = False
        self.training_data = []
    
    def train(self, data: List[float]):
        """Train the anomaly detection model."""
        if len(data) < 5:
            logger.warning("Insufficient training data for anomaly detection")
            return
        
        self.training_data = data
        self.is_trained = True
        logger.info("Anomaly detection model trained")
    
    def detect_anomaly(self, current_value: float, recent_data: List[float]) -> bool:
        """Detect anomaly in current value."""
        if not self.is_trained or len(recent_data) < 5:
            return False
        
        # Calculate simple statistics
        mean_val = sum(recent_data) / len(recent_data)
        std_dev = (sum((x - mean_val) ** 2 for x in recent_data) / len(recent_data)) ** 0.5
        
        # Anomaly if current value is more than 2 standard deviations from mean
        return abs(current_value - mean_val) > 2 * std_dev
    
    def predict_execution_time(self, recent_data: List[float]) -> float:
        """Predict task execution time."""
        if not self.is_trained or len(recent_data) < 5:
            return sum(recent_data) / len(recent_data) if recent_data else 0.0
        
        # Simple average prediction
        return sum(recent_data[-5:]) / 5


class ManagedTask:
    """Task with lifecycle management."""
    
    def __init__(self, task_id: str, job_func: Callable, args: tuple = (), kwargs: Dict[str, Any] = None):
        self.task_id = task_id
        self.job_func = job_func
        self.args = args
        self.kwargs = kwargs or {}
        self.state = TaskState.CREATED
        self.created_time = datetime.datetime.now()
        self.last_state_change = datetime.datetime.now()
        self.start_time = None
        self.end_time = None
        self.result = None
        self.error = None
        self.snapshots: List[TaskSnapshot] = []
        self.metrics = {
            "execution_duration": [],
            "cpu_usage": [],
            "memory_usage": [],
            "retries": 0
        }
        self.max_retries = 3
        self.retry_interval = 60  # seconds
        self.anomaly_detector = AnomalyDetector()
    
    def run(self) -> Any:
        """Run the task with lifecycle management."""
        if not TaskStateMachine.transition(self, TaskState.RUNNING):
            return None
        
        self.start_time = datetime.datetime.now()
        
        try:
            # Create snapshot before execution
            self.create_snapshot()
            
            # Execute the task
            result = self.job_func(*self.args, **self.kwargs)
            
            # Update metrics
            duration = (datetime.datetime.now() - self.start_time).total_seconds()
            self.metrics["execution_duration"].append(duration)
            
            # Train anomaly detector
            self.anomaly_detector.train(self.metrics["execution_duration"])
            
            self.result = result
            TaskStateMachine.transition(self, TaskState.COMPLETED)
            return result
        except Exception as e:
            duration = (datetime.datetime.now() - self.start_time).total_seconds()
            self.metrics["execution_duration"].append(duration)
            self.metrics["retries"] += 1
            
            self.error = str(e)
            logger.error(f"Task {self.task_id} failed: {e}")
            
            if self.metrics["retries"] < self.max_retries:
                TaskStateMachine.transition(self, TaskState.RETRYING)
                # Exponential backoff for retry interval
                backoff_interval = self.retry_interval * (2 ** (self.metrics["retries"] - 1))
                time.sleep(backoff_interval)
                return self.run()  # Retry
            else:
                TaskStateMachine.transition(self, TaskState.FAILED)
                return None
    
    def pause(self) -> bool:
        """Pause the task."""
        if TaskStateMachine.transition(self, TaskState.PAUSED):
            self.create_snapshot()
            return True
        return False
    
    def resume(self) -> bool:
        """Resume the task."""
        if TaskStateMachine.transition(self, TaskState.RUNNING):
            return True
        return False
    
    def terminate(self) -> bool:
        """Terminate the task."""
        return TaskStateMachine.transition(self, TaskState.TERMINATED)
    
    def archive(self) -> bool:
        """Archive the task."""
        if TaskStateMachine.transition(self, TaskState.ARCHIVED):
            self.create_snapshot()
            return True
        return False
    
    def create_snapshot(self) -> TaskSnapshot:
        """Create a snapshot of the task's current state."""
        context = {
            "args": self.args,
            "kwargs": self.kwargs,
            "current_result": self.result,
            "metrics": self.metrics.copy()
        }
        snapshot = TaskSnapshot(self.task_id, self.state, context)
        self.snapshots.append(snapshot)
        logger.info(f"Snapshot created for task {self.task_id}: {snapshot.snapshot_id}")
        return snapshot
    
    def restore_from_snapshot(self, snapshot_id: str) -> bool:
        """Restore task from a snapshot."""
        for snapshot in self.snapshots:
            if snapshot.snapshot_id == snapshot_id:
                self.state = snapshot.state
                self.args = snapshot.context["args"]
                self.kwargs = snapshot.context["kwargs"]
                self.result = snapshot.context["current_result"]
                self.metrics = snapshot.context["metrics"].copy()
                self.last_state_change = datetime.datetime.now()
                logger.info(f"Task {self.task_id} restored from snapshot: {snapshot_id}")
                return True
        logger.error(f"Snapshot not found for task {self.task_id}: {snapshot_id}")
        return False
    
    def check_anomaly(self) -> bool:
        """Check if the task is behaving anomalously."""
        if not self.metrics["execution_duration"]:
            return False
        
        recent_durations = self.metrics["execution_duration"][-10:]
        if len(recent_durations) < 10:
            return False
        
        current_duration = recent_durations[-1]
        return self.anomaly_detector.detect_anomaly(current_duration, recent_durations)


class TaskLifecycleManager:
    """Manages the lifecycle of multiple tasks."""
    
    def __init__(self):
        self.tasks: Dict[str, ManagedTask] = {}
        self.task_lock = threading.Lock()
        self.audit_logs: List[Dict[str, Any]] = []
        self.monitoring_thread = None
        self.running = False
    
    def start(self):
        """Start the lifecycle manager."""
        self.running = True
        self.monitoring_thread = threading.Thread(target=self._monitor_tasks)
        self.monitoring_thread.daemon = True
        self.monitoring_thread.start()
        logger.info("Task lifecycle manager started")
    
    def stop(self):
        """Stop the lifecycle manager."""
        self.running = False
        if self.monitoring_thread:
            self.monitoring_thread.join(timeout=5)
        logger.info("Task lifecycle manager stopped")
    
    def create_task(self, task_id: str, job_func: Callable, args: tuple = (), kwargs: Dict[str, Any] = None) -> ManagedTask:
        """Create a new managed task."""
        with self.task_lock:
            if task_id not in self.tasks:
                task = ManagedTask(task_id, job_func, args, kwargs)
                self.tasks[task_id] = task
                self._log_audit(task_id, "created", "Task created")
                logger.info(f"Managed task created: {task_id}")
                return task
            logger.error(f"Task with ID {task_id} already exists")
            return None
    
    def get_task(self, task_id: str) -> Optional[ManagedTask]:
        """Get a task by ID."""
        return self.tasks.get(task_id)
    
    def run_task(self, task_id: str) -> Any:
        """Run a task."""
        task = self.get_task(task_id)
        if task:
            self._log_audit(task_id, "run_requested", "Task run requested")
            return task.run()
        return None
    
    def pause_task(self, task_id: str) -> bool:
        """Pause a task."""
        task = self.get_task(task_id)
        if task:
            result = task.pause()
            if result:
                self._log_audit(task_id, "paused", "Task paused")
            return result
        return False
    
    def resume_task(self, task_id: str) -> bool:
        """Resume a task."""
        task = self.get_task(task_id)
        if task:
            result = task.resume()
            if result:
                self._log_audit(task_id, "resumed", "Task resumed")
            return result
        return False
    
    def terminate_task(self, task_id: str) -> bool:
        """Terminate a task."""
        task = self.get_task(task_id)
        if task:
            result = task.terminate()
            if result:
                self._log_audit(task_id, "terminated", "Task terminated")
            return result
        return False
    
    def archive_task(self, task_id: str) -> bool:
        """Archive a task."""
        task = self.get_task(task_id)
        if task:
            result = task.archive()
            if result:
                self._log_audit(task_id, "archived", "Task archived")
            return result
        return False
    
    def _monitor_tasks(self):
        """Monitor tasks for anomalies."""
        while self.running:
            with self.task_lock:
                for task_id, task in self.tasks.items():
                    if task.state == TaskState.RUNNING:
                        if task.check_anomaly():
                            logger.warning(f"Anomaly detected for task {task_id}")
                            self._log_audit(task_id, "anomaly_detected", "Anomaly detected")
                            # Implement fault tolerance strategy
                            self._handle_anomaly(task)
            
            time.sleep(30)  # Check every 30 seconds
    
    def _handle_anomaly(self, task: ManagedTask):
        """Handle detected anomalies."""
        # Simple fault tolerance strategy: pause and retry
        logger.info(f"Handling anomaly for task {task.task_id}")
        task.pause()
        # Wait a bit before resuming
        time.sleep(60)
        task.resume()
    
    def _log_audit(self, task_id: str, action: str, description: str):
        """Log an audit entry."""
        audit_entry = {
            "task_id": task_id,
            "action": action,
            "description": description,
            "timestamp": datetime.datetime.now().isoformat()
        }
        self.audit_logs.append(audit_entry)
    
    def get_audit_logs(self, task_id: Optional[str] = None) -> List[Dict[str, Any]]:
        """Get audit logs."""
        if task_id:
            return [log for log in self.audit_logs if log["task_id"] == task_id]
        return self.audit_logs.copy()
