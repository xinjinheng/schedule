"""Task dependency and workflow engine."""

import datetime
import json
import logging
import threading
import time
from typing import Dict, List, Optional, Set, Callable, Any, Union
from concurrent.futures import ThreadPoolExecutor

logger = logging.getLogger("schedule.workflow")


class NodeType:
    """Workflow node types."""
    TASK = "task"
    BRANCH = "branch"
    LOOP = "loop"
    PARALLEL = "parallel"


class Node:
    """Workflow node representing a task or control flow element."""
    
    def __init__(self, node_id: str, node_type: str = NodeType.TASK, **kwargs):
        self.node_id = node_id
        self.node_type = node_type
        self.job_func: Optional[Callable] = kwargs.get("job_func")
        self.dependencies: List[str] = kwargs.get("dependencies", [])
        self.branch_conditions: Dict[str, str] = kwargs.get("branch_conditions", {})
        self.loop_condition: str = kwargs.get("loop_condition", "")
        self.loop_max_iterations: int = kwargs.get("loop_max_iterations", 10)
        self.max_parallel: int = kwargs.get("max_parallel", 5)
        self.status = "pending"
        self.input_data: Dict[str, Any] = {}
        self.output_data: Dict[str, Any] = {}
        self.start_time: Optional[datetime.datetime] = None
        self.end_time: Optional[datetime.datetime] = None
        self.error: Optional[str] = None
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert node to dictionary."""
        return {
            "node_id": self.node_id,
            "node_type": self.node_type,
            "dependencies": self.dependencies,
            "branch_conditions": self.branch_conditions,
            "loop_condition": self.loop_condition,
            "loop_max_iterations": self.loop_max_iterations,
            "max_parallel": self.max_parallel,
            "status": self.status,
            "input_data": self.input_data,
            "output_data": self.output_data
        }
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "Node":
        """Create node from dictionary."""
        return cls(
            node_id=data["node_id"],
            node_type=data["node_type"],
            dependencies=data["dependencies"],
            branch_conditions=data["branch_conditions"],
            loop_condition=data["loop_condition"],
            loop_max_iterations=data["loop_max_iterations"],
            max_parallel=data["max_parallel"]
        )


class Workflow:
    """Represents a workflow with nodes and dependencies."""
    
    def __init__(self, workflow_id: str, version: str = "1.0"):
        self.workflow_id = workflow_id
        self.version = version
        self.nodes: Dict[str, Node] = {}
        self.edges: Dict[str, List[str]] = {}
        self.status = "pending"
        self.created_time = datetime.datetime.now()
        self.start_time: Optional[datetime.datetime] = None
        self.end_time: Optional[datetime.datetime] = None
        self.context: Dict[str, Any] = {}
        self.execution_history: List[Dict[str, Any]] = []
    
    def add_node(self, node: Node):
        """Add a node to the workflow."""
        self.nodes[node.node_id] = node
        self.edges[node.node_id] = node.dependencies
    
    def remove_node(self, node_id: str):
        """Remove a node from the workflow."""
        if node_id in self.nodes:
            del self.nodes[node_id]
            del self.edges[node_id]
            # Remove dependencies to this node
            for node in self.nodes.values():
                if node_id in node.dependencies:
                    node.dependencies.remove(node_id)
    
    def to_json(self) -> str:
        """Convert workflow to JSON."""
        return json.dumps({
            "workflow_id": self.workflow_id,
            "version": self.version,
            "nodes": {node_id: node.to_dict() for node_id, node in self.nodes.items()},
            "edges": self.edges,
            "status": self.status
        }, indent=2, default=str)
    
    @classmethod
    def from_json(cls, json_str: str) -> "Workflow":
        """Create workflow from JSON."""
        data = json.loads(json_str)
        workflow = cls(
            workflow_id=data["workflow_id"],
            version=data["version"]
        )
        
        for node_id, node_data in data["nodes"].items():
            node = Node.from_dict(node_data)
            workflow.add_node(node)
        
        workflow.edges = data["edges"]
        workflow.status = data["status"]
        return workflow
    
    def has_cycle(self) -> bool:
        """Check if the workflow has a dependency cycle."""
        # Kahn's algorithm for cycle detection
        in_degree = {node_id: 0 for node_id in self.nodes}
        
        # Build in-degree dictionary
        for node_id in self.nodes:
            for dep in self.edges[node_id]:
                if dep in in_degree:
                    in_degree[dep] += 1
        
        # Initialize queue with nodes having in-degree 0
        queue = [node_id for node_id, degree in in_degree.items() if degree == 0]
        
        processed = 0
        
        while queue:
            current = queue.pop(0)
            processed += 1
            
            # Reduce in-degree of dependent nodes
            for node_id in self.nodes:
                if current in self.edges[node_id]:
                    in_degree[node_id] -= 1
                    if in_degree[node_id] == 0:
                        queue.append(node_id)
        
        # If processed nodes count != total nodes, there's a cycle
        return processed != len(self.nodes)
    
    def topological_sort(self) -> List[str]:
        """Perform topological sort on nodes."""
        in_degree = {node_id: 0 for node_id in self.nodes}
        
        # Build in-degree dictionary
        for node_id in self.nodes:
            for dep in self.edges[node_id]:
                if dep in in_degree:
                    in_degree[dep] += 1
        
        # Initialize queue with nodes having in-degree 0
        queue = [node_id for node_id, degree in in_degree.items() if degree == 0]
        result = []
        
        while queue:
            current = queue.pop(0)
            result.append(current)
            
            # Reduce in-degree of dependent nodes
            for node_id in self.nodes:
                if current in self.edges[node_id]:
                    in_degree[node_id] -= 1
                    if in_degree[node_id] == 0:
                        queue.append(node_id)
        
        return result


class WorkflowEngine:
    """Executes workflows with dependency management."""
    
    def __init__(self, max_workers: int = 10):
        self.max_workers = max_workers
        self.executing_workflows: Dict[str, Workflow] = {}
        self.executor = ThreadPoolExecutor(max_workers=max_workers)
    
    def execute_workflow(self, workflow: Workflow, context: Optional[Dict[str, Any]] = None) -> bool:
        """Execute a workflow."""
        if workflow.has_cycle():
            logger.error(f"Workflow {workflow.workflow_id} has a dependency cycle")
            return False
        
        if workflow.workflow_id in self.executing_workflows:
            logger.error(f"Workflow {workflow.workflow_id} is already executing")
            return False
        
        workflow.status = "running"
        workflow.start_time = datetime.datetime.now()
        workflow.context = context or {}
        self.executing_workflows[workflow.workflow_id] = workflow
        
        # Start execution in a separate thread
        self.executor.submit(self._execute_workflow_internal, workflow)
        return True
    
    def _execute_workflow_internal(self, workflow: Workflow):
        """Internal workflow execution."""
        try:
            # Get topological order
            topo_order = workflow.topological_sort()
            logger.info(f"Workflow {workflow.workflow_id} execution order: {topo_order}")
            
            for node_id in topo_order:
                node = workflow.nodes[node_id]
                
                # Check if all dependencies are completed
                all_deps_completed = True
                for dep_id in node.dependencies:
                    if workflow.nodes[dep_id].status != "completed":
                        all_deps_completed = False
                        break
                
                if not all_deps_completed:
                    continue
                
                # Execute node based on type
                if node.node_type == NodeType.TASK:
                    self._execute_task_node(workflow, node)
                elif node.node_type == NodeType.BRANCH:
                    self._execute_branch_node(workflow, node)
                elif node.node_type == NodeType.LOOP:
                    self._execute_loop_node(workflow, node)
                elif node.node_type == NodeType.PARALLEL:
                    self._execute_parallel_node(workflow, node)
            
            # Check if all nodes are completed
            all_completed = all(node.status == "completed" for node in workflow.nodes.values())
            workflow.status = "completed" if all_completed else "failed"
            workflow.end_time = datetime.datetime.now()
            
        except Exception as e:
            logger.error(f"Workflow {workflow.workflow_id} execution failed: {e}")
            workflow.status = "failed"
            workflow.end_time = datetime.datetime.now()
        finally:
            del self.executing_workflows[workflow.workflow_id]
    
    def _execute_task_node(self, workflow: Workflow, node: Node):
        """Execute a task node."""
        try:
            node.status = "running"
            node.start_time = datetime.datetime.now()
            
            # Pass context and input data
            result = node.job_func(workflow.context, **node.input_data)
            
            node.output_data = result if result is not None else {}
            node.status = "completed"
            node.end_time = datetime.datetime.now()
            
            # Update workflow context with output
            workflow.context.update(node.output_data)
            
            logger.info(f"Node {node.node_id} executed successfully")
        except Exception as e:
            node.status = "failed"
            node.end_time = datetime.datetime.now()
            node.error = str(e)
            logger.error(f"Node {node.node_id} execution failed: {e}")
    
    def _execute_branch_node(self, workflow: Workflow, node: Node):
        """Execute a branch node."""
        try:
            node.status = "running"
            node.start_time = datetime.datetime.now()
            
            # Evaluate branch conditions
            selected_branch = None
            for branch_id, condition in node.branch_conditions.items():
                # Simple condition evaluation (enhance with proper parser)
                if condition == "default" or eval(condition, {}, workflow.context):
                    selected_branch = branch_id
                    break
            
            node.output_data = {"selected_branch": selected_branch}
            node.status = "completed"
            node.end_time = datetime.datetime.now()
            
            logger.info(f"Branch node {node.node_id} selected branch: {selected_branch}")
        except Exception as e:
            node.status = "failed"
            node.end_time = datetime.datetime.now()
            node.error = str(e)
            logger.error(f"Branch node {node.node_id} execution failed: {e}")
    
    def _execute_loop_node(self, workflow: Workflow, node: Node):
        """Execute a loop node."""
        try:
            node.status = "running"
            node.start_time = datetime.datetime.now()
            
            iterations = 0
            loop_result = {}
            
            while iterations < node.loop_max_iterations:
                # Evaluate loop condition
                if node.loop_condition and not eval(node.loop_condition, {}, workflow.context):
                    break
                
                # Execute loop body (simplified - in real implementation, this would execute child nodes)
                iterations += 1
                time.sleep(0.5)  # Simulate work
            
            node.output_data = {"iterations": iterations, "result": loop_result}
            node.status = "completed"
            node.end_time = datetime.datetime.now()
            
            logger.info(f"Loop node {node.node_id} completed in {iterations} iterations")
        except Exception as e:
            node.status = "failed"
            node.end_time = datetime.datetime.now()
            node.error = str(e)
            logger.error(f"Loop node {node.node_id} execution failed: {e}")
    
    def _execute_parallel_node(self, workflow: Workflow, node: Node):
        """Execute a parallel node."""
        try:
            node.status = "running"
            node.start_time = datetime.datetime.now()
            
            # Get child nodes (simplified - in real implementation, this would get nodes in parallel group)
            child_nodes = [n for n in workflow.nodes.values() if node.node_id in n.dependencies]
            
            # Execute child nodes in parallel
            with ThreadPoolExecutor(max_workers=node.max_parallel) as parallel_executor:
                futures = []
                for child_node in child_nodes:
                    futures.append(parallel_executor.submit(self._execute_task_node, workflow, child_node))
                
                # Wait for all futures to complete
                for future in futures:
                    future.result()
            
            node.status = "completed"
            node.end_time = datetime.datetime.now()
            
            logger.info(f"Parallel node {node.node_id} completed")
        except Exception as e:
            node.status = "failed"
            node.end_time = datetime.datetime.now()
            node.error = str(e)
            logger.error(f"Parallel node {node.node_id} execution failed: {e}")
    
    def pause_workflow(self, workflow_id: str) -> bool:
        """Pause a running workflow."""
        if workflow_id in self.executing_workflows:
            workflow = self.executing_workflows[workflow_id]
            workflow.status = "paused"
            logger.info(f"Workflow {workflow_id} paused")
            return True
        return False
    
    def resume_workflow(self, workflow_id: str) -> bool:
        """Resume a paused workflow."""
        if workflow_id in self.executing_workflows:
            workflow = self.executing_workflows[workflow_id]
            workflow.status = "running"
            logger.info(f"Workflow {workflow_id} resumed")
            return True
        return False
    
    def terminate_workflow(self, workflow_id: str) -> bool:
        """Terminate a running workflow."""
        if workflow_id in self.executing_workflows:
            workflow = self.executing_workflows[workflow_id]
            workflow.status = "terminated"
            workflow.end_time = datetime.datetime.now()
            del self.executing_workflows[workflow_id]
            logger.info(f"Workflow {workflow_id} terminated")
            return True
        return False
    
    def get_workflow_status(self, workflow_id: str) -> Optional[str]:
        """Get the status of a workflow."""
        if workflow_id in self.executing_workflows:
            return self.executing_workflows[workflow_id].status
        return None
