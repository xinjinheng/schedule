"""Distributed task scheduling module for schedule library."""

import datetime
import json
import logging
import threading
import time
from typing import Dict, List, Optional, Set, Tuple, Any

logger = logging.getLogger("schedule.distributed")


class Node:
    """Represents a distributed node."""
    
    def __init__(self, node_id: str, host: str, port: int):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.status = "active"
        self.last_heartbeat = datetime.datetime.now()
        self.load = {
            "cpu_usage": 0.0,
            "memory_usage": 0.0,
            "running_tasks": 0,
            "task_queue_length": 0
        }
        self.performance_metrics = {
            "avg_task_duration": 0.0,
            "success_rate": 1.0,
            "network_latency": 0.0
        }
    
    def update_heartbeat(self):
        """Update the last heartbeat time."""
        self.last_heartbeat = datetime.datetime.now()
    
    def update_load(self, load_data: Dict[str, Any]):
        """Update the node's load information."""
        self.load.update(load_data)
    
    def update_performance(self, performance_data: Dict[str, Any]):
        """Update the node's performance metrics."""
        self.performance_metrics.update(performance_data)
    
    def is_alive(self, timeout: int = 30) -> bool:
        """Check if the node is alive based on heartbeat."""
        return (datetime.datetime.now() - self.last_heartbeat).total_seconds() < timeout


class Task:
    """Represents a distributed task."""
    
    def __init__(self, task_id: str, job_func: str, args: Tuple = (), kwargs: Dict = None, 
                 priority: int = 0, resource_requirements: Dict = None, 
                 dependencies: List[str] = None, retry_count: int = 0, 
                 retry_interval: int = 60):
        self.task_id = task_id
        self.job_func = job_func
        self.args = args
        self.kwargs = kwargs or {}
        self.priority = priority
        self.resource_requirements = resource_requirements or {}
        self.dependencies = dependencies or []
        self.status = "pending"
        self.assigned_node = None
        self.created_time = datetime.datetime.now()
        self.start_time = None
        self.end_time = None
        self.result = None
        self.error = None
        self.retry_count = retry_count
        self.max_retries = 3
        self.retry_interval = retry_interval
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert task to dictionary for serialization."""
        return {
            "task_id": self.task_id,
            "job_func": self.job_func,
            "args": self.args,
            "kwargs": self.kwargs,
            "priority": self.priority,
            "resource_requirements": self.resource_requirements,
            "dependencies": self.dependencies,
            "status": self.status,
            "assigned_node": self.assigned_node,
            "created_time": self.created_time.isoformat(),
            "start_time": self.start_time.isoformat() if self.start_time else None,
            "end_time": self.end_time.isoformat() if self.end_time else None,
            "result": self.result,
            "error": self.error,
            "retry_count": self.retry_count,
            "max_retries": self.max_retries,
            "retry_interval": self.retry_interval
        }
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "Task":
        """Create task from dictionary."""
        task = cls(
            task_id=data["task_id"],
            job_func=data["job_func"],
            args=tuple(data["args"]),
            kwargs=data["kwargs"],
            priority=data["priority"],
            resource_requirements=data["resource_requirements"],
            dependencies=data["dependencies"]
        )
        task.status = data["status"]
        task.assigned_node = data["assigned_node"]
        task.created_time = datetime.datetime.fromisoformat(data["created_time"])
        task.start_time = datetime.datetime.fromisoformat(data["start_time"]) if data["start_time"] else None
        task.end_time = datetime.datetime.fromisoformat(data["end_time"]) if data["end_time"] else None
        task.result = data["result"]
        task.error = data["error"]
        task.retry_count = data["retry_count"]
        task.max_retries = data["max_retries"]
        task.retry_interval = data["retry_interval"]
        return task


class Coordinator:
    """Central coordinator for distributed task scheduling."""
    
    def __init__(self, host: str = "localhost", port: int = 8080, is_master: bool = True):
        self.host = host
        self.port = port
        self.is_master = is_master
        self.nodes: Dict[str, Node] = {}
        self.tasks: Dict[str, Task] = {}
        self.task_queue: List[Task] = []
        self.node_lock = threading.Lock()
        self.task_lock = threading.Lock()
        self.heartbeat_thread = None
        self.scheduling_thread = None
        self.running = False
    
    def start(self):
        """Start the coordinator."""
        self.running = True
        self.heartbeat_thread = threading.Thread(target=self._monitor_heartbeats)
        self.heartbeat_thread.daemon = True
        self.heartbeat_thread.start()
        
        self.scheduling_thread = threading.Thread(target=self._schedule_tasks)
        self.scheduling_thread.daemon = True
        self.scheduling_thread.start()
        
        logger.info(f"Coordinator started on {self.host}:{self.port} (master: {self.is_master})")
    
    def stop(self):
        """Stop the coordinator."""
        self.running = False
        if self.heartbeat_thread:
            self.heartbeat_thread.join(timeout=5)
        if self.scheduling_thread:
            self.scheduling_thread.join(timeout=5)
        logger.info("Coordinator stopped")
    
    def register_node(self, node_id: str, host: str, port: int) -> bool:
        """Register a new node."""
        with self.node_lock:
            if node_id not in self.nodes:
                self.nodes[node_id] = Node(node_id, host, port)
                logger.info(f"Node registered: {node_id} ({host}:{port})")
                return True
            return False
    
    def update_node_status(self, node_id: str, load_data: Dict[str, Any], performance_data: Dict[str, Any]):
        """Update node status and load information."""
        with self.node_lock:
            if node_id in self.nodes:
                node = self.nodes[node_id]
                node.update_heartbeat()
                node.update_load(load_data)
                node.update_performance(performance_data)
    
    def submit_task(self, task: Task) -> bool:
        """Submit a new task to the queue."""
        with self.task_lock:
            if task.task_id not in self.tasks:
                self.tasks[task.task_id] = task
                self.task_queue.append(task)
                # Sort queue by priority (higher first) and creation time
                self.task_queue.sort(key=lambda t: (-t.priority, t.created_time))
                logger.info(f"Task submitted: {task.task_id}")
                return True
            return False
    
    def get_task(self, node_id: str) -> Optional[Task]:
        """Get a task for a node."""
        with self.task_lock:
            for task in self.task_queue:
                if task.status == "pending" and self._can_node_handle_task(self.nodes.get(node_id), task):
                    task.status = "assigned"
                    task.assigned_node = node_id
                    self.task_queue.remove(task)
                    logger.info(f"Task assigned: {task.task_id} to node {node_id}")
                    return task
            return None
    
    def update_task_status(self, task_id: str, status: str, result: Any = None, error: str = None):
        """Update the status of a task."""
        with self.task_lock:
            if task_id in self.tasks:
                task = self.tasks[task_id]
                task.status = status
                if status == "running":
                    task.start_time = datetime.datetime.now()
                elif status == "completed":
                    task.end_time = datetime.datetime.now()
                    task.result = result
                elif status == "failed":
                    task.end_time = datetime.datetime.now()
                    task.error = error
                    task.retry_count += 1
                    # Retry logic
                    if task.retry_count < task.max_retries:
                        task.status = "pending"
                        task.assigned_node = None
                        self.task_queue.append(task)
                        self.task_queue.sort(key=lambda t: (-t.priority, t.created_time))
                        logger.info(f"Task {task_id} failed, retrying... ({task.retry_count}/{task.max_retries})")
    
    def _monitor_heartbeats(self):
        """Monitor node heartbeats and remove dead nodes."""
        while self.running:
            with self.node_lock:
                dead_nodes = []
                for node_id, node in self.nodes.items():
                    if not node.is_alive():
                        dead_nodes.append(node_id)
                
                for node_id in dead_nodes:
                    del self.nodes[node_id]
                    logger.warning(f"Node removed (dead): {node_id}")
            
            time.sleep(10)
    
    def _schedule_tasks(self):
        """Schedule pending tasks to available nodes."""
        while self.running:
            with self.node_lock:
                available_nodes = [node for node in self.nodes.values() if node.status == "active" and node.is_alive()]
            
            if not available_nodes:
                time.sleep(5)
                continue
            
            # Simple load balancing: assign to node with least running tasks
            available_nodes.sort(key=lambda node: node.load["running_tasks"])
            
            with self.task_lock:
                for task in self.task_queue:
                    if task.status == "pending":
                        for node in available_nodes:
                            if self._can_node_handle_task(node, task):
                                task.status = "assigned"
                                task.assigned_node = node.node_id
                                self.task_queue.remove(task)
                                logger.info(f"Task scheduled: {task.task_id} to node {node.node_id}")
                                break
            
            time.sleep(1)
    
    def _can_node_handle_task(self, node: Optional[Node], task: Task) -> bool:
        """Check if a node can handle a task."""
        if not node or not node.is_alive():
            return False
        
        # Check resource requirements
        reqs = task.resource_requirements
        if reqs.get("cpu_usage", 0) > (100 - node.load["cpu_usage"]):
            return False
        if reqs.get("memory_usage", 0) > (100 - node.load["memory_usage"]):
            return False
        if reqs.get("max_running_tasks", 0) > node.load["running_tasks"]:
            return False
        
        return True


class DistributedScheduler:
    """Distributed scheduler client."""
    
    def __init__(self, coordinator_url: str, node_id: str, host: str, port: int):
        self.coordinator_url = coordinator_url
        self.node_id = node_id
        self.host = host
        self.port = port
        self.running = False
        self.heartbeat_thread = None
        self.task_execution_thread = None
        self.registered = False
    
    def start(self):
        """Start the distributed scheduler."""
        self.running = True
        
        # Register with coordinator
        if self._register_with_coordinator():
            self.registered = True
            
            # Start heartbeat thread
            self.heartbeat_thread = threading.Thread(target=self._send_heartbeats)
            self.heartbeat_thread.daemon = True
            self.heartbeat_thread.start()
            
            # Start task execution thread
            self.task_execution_thread = threading.Thread(target=self._execute_tasks)
            self.task_execution_thread.daemon = True
            self.task_execution_thread.start()
            
            logger.info(f"Distributed scheduler started for node {self.node_id}")
        else:
            logger.error(f"Failed to register node {self.node_id} with coordinator")
    
    def stop(self):
        """Stop the distributed scheduler."""
        self.running = False
        if self.heartbeat_thread:
            self.heartbeat_thread.join(timeout=5)
        if self.task_execution_thread:
            self.task_execution_thread.join(timeout=5)
        logger.info(f"Distributed scheduler stopped for node {self.node_id}")
    
    def _register_with_coordinator(self) -> bool:
        """Register with the central coordinator."""
        try:
            response = requests.post(f"{self.coordinator_url}/register", json={
                "node_id": self.node_id,
                "host": self.host,
                "port": self.port
            })
            return response.status_code == 200
        except requests.exceptions.RequestException as e:
            logger.error(f"Registration failed: {e}")
            return False
    
    def _send_heartbeats(self):
        """Send periodic heartbeats to the coordinator."""
        while self.running and self.registered:
            try:
                # Simulate load data (replace with actual system metrics)
                load_data = {
                    "cpu_usage": 45.0,
                    "memory_usage": 60.0,
                    "running_tasks": 2,
                    "task_queue_length": 0
                }
                
                performance_data = {
                    "avg_task_duration": 12.5,
                    "success_rate": 0.98,
                    "network_latency": 15.2
                }
                
                response = requests.post(f"{self.coordinator_url}/heartbeat", json={
                    "node_id": self.node_id,
                    "load_data": load_data,
                    "performance_data": performance_data
                })
                
                if response.status_code != 200:
                    logger.warning(f"Heartbeat failed: {response.text}")
            except requests.exceptions.RequestException as e:
                logger.error(f"Heartbeat error: {e}")
            
            time.sleep(5)
    
    def _execute_tasks(self):
        """Execute tasks assigned by the coordinator."""
        while self.running and self.registered:
            try:
                # Get a task from coordinator
                response = requests.post(f"{self.coordinator_url}/get_task", json={"node_id": self.node_id})
                
                if response.status_code == 200:
                    task_data = response.json()
                    if task_data:
                        task = Task.from_dict(task_data)
                        logger.info(f"Executing task: {task.task_id}")
                        
                        # Update task status to running
                        requests.post(f"{self.coordinator_url}/update_task", json={
                            "task_id": task.task_id,
                            "status": "running"
                        })
                        
                        # Execute the task (simplified: in real implementation, this would import and run the function)
                        try:
                            # For demonstration, we'll just sleep and return a result
                            time.sleep(2)
                            result = f"Task {task.task_id} executed successfully"
                            
                            # Update task status to completed
                            requests.post(f"{self.coordinator_url}/update_task", json={
                                "task_id": task.task_id,
                                "status": "completed",
                                "result": result
                            })
                        except Exception as e:
                            # Update task status to failed
                            requests.post(f"{self.coordinator_url}/update_task", json={
                                "task_id": task.task_id,
                                "status": "failed",
                                "error": str(e)
                            })
            except requests.exceptions.RequestException as e:
                logger.error(f"Task execution error: {e}")
            
            time.sleep(1)
