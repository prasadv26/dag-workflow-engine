# WorkflowEngine Documentation

## Problem Statement

**WorkflowEngine** solves real-world workflow orchestration challenges:

- **Complex Dependencies**: Tasks can't execute until prerequisites complete
- **Dynamic Task Generation**: Workflows spawn new tasks based on runtime results  
- **Version Management**: Multiple workflow versions run simultaneously without interference
- **Fault Tolerance**: System crashes don't lose workflow progress
- **Resource Control**: Concurrency limits prevent system overload

**Example Scenario**: A data pipeline fetches data, then dynamically creates validation tasks based on data characteristics, while multiple pipeline versions run concurrently.

---

## Architecture Diagram

![alt text](image.png)

## DAG Execution Flow

### Basic Workflow Structure
```
┌─────────────┐
│ fetch_data  │ ← Starting task (no dependencies)
└──────┬──────┘
       ↓
┌─────────────┐
│ clean_data  │ ← Dynamic task (generates children)
│ (dynamic)   │
└──────┬──────┘
       ↓
┌─────────────┐
│ log_result  │ ← Final task
└─────────────┘
       ↑
   ┌───┴────┐    ← Dynamic tasks generated at runtime
   ↓        ↓
┌──────────┐┌──────────┐
│validate_1││validate_2│  child1 and child 2 of clean_data task
└──────────┘└──────────┘
```

### Task Lifecycle
```
PENDING → RUNNING → SUCCESS
    ↓        ↓         ↑
    └──→ FAILED ←──────┘
```

### Concurrent Versions
```
Version v1               Version v2
──────────               ──────────
┌─────────┐             ┌─────────┐
│ Task A  │             │ Task A  │
└────┬────┘             └────┬────┘
     ↓                       ↓
┌─────────┐             ┌─────────┐
│ Task B  │             │ Task C  │ ← Different logic
└─────────┘             └─────────┘

Both execute simultaneously without interference
```

## Database Schema

```sql
-- Workflow executions
workflow_runs (
    run_id TEXT PRIMARY KEY,     -- unique: name__version__uuid
    name TEXT,                   -- workflow name
    version TEXT,                -- workflow version  
    status TEXT,                 -- RUNNING/SUCCESS/FAILED
    created_at TEXT,
    completed_at TEXT
)

-- Individual tasks
tasks (
    run_id TEXT,                 -- links to workflow
    task_uid TEXT,               -- unique task instance
    task_id TEXT,                -- task type
    dependencies TEXT,           -- JSON array
    runtime REAL,                -- execution time
    is_dynamic INTEGER,          -- spawns children?
    status TEXT,                 -- PENDING/RUNNING/SUCCESS/FAILED
    created_at TEXT,
    started_at TEXT,
    finished_at TEXT,
    error TEXT,
    PRIMARY KEY (run_id, task_uid)
)
```

## Core API

### Workflow Management
```python
engine = WorkflowEngine("workflow.db", max_concurrency=4)

# Start workflow immediately
run_id = await engine.start_workflow(workflow_dict)

# Prepare without starting
run_id = engine.prepare_workflow(workflow_dict)

# Wait for completion
await engine.wait_for_completion(run_id)

# Recover crashed workflows
await engine.recover_workflows()
```

### Workflow Definition Format
```python
workflow = {
    "version": "v1",
    "name": "data_pipeline",
    "tasks": [
        {
            "id": "fetch_data",
            "dependencies": [],
            "runtime": 2.0,
            "dynamic": False
        },
        {
            "id": "clean_data", 
            "dependencies": ["fetch_data"],
            "runtime": 1.5,
            "dynamic": True  # Generates child tasks
        },
        {
            "id": "log_result",
            "dependencies": ["clean_data"],
            "runtime": 1.0,
            "dynamic": False
        }
    ]
}
```

### Query Operations
```python
# List all workflows
runs = engine.get_runs()

# Get tasks for specific run
tasks = engine.get_tasks(run_id)

# Check workflow status
status = engine.get_status(run_id)
```

## Dynamic Task Generation

### Default Behavior
When a dynamic task completes, it automatically generates:
```python
[
    {"id": f"{task_id}_child_1", "dependencies": [task_uid], "runtime": 1},
    {"id": f"{task_id}_child_2", "dependencies": [task_uid], "runtime": 1}
]
```

### Custom Generators
```python
def advanced_processor(task_row):
    """Custom generator creates validation pipeline"""
    task_uid = task_row['task_uid']
    
    return [
        {"id": "validate_schema", "dependencies": [task_uid], "runtime": 1.5},
        {"id": "validate_data", "dependencies": [task_uid], "runtime": 2.0},
        {"id": "generate_report", "dependencies": ["validate_schema", "validate_data"], "runtime": 1.0}
    ]

# Register custom generator
engine.register_dynamic_generator("data_processor", advanced_processor)
```

## Usage Examples

### Basic Workflow
```python
import asyncio
from workflow_engine import WorkflowEngine

async def run_pipeline():
    engine = WorkflowEngine("workflows.db", max_concurrency=4)
    
    workflow = {
        "version": "v1",
        "name": "data_pipeline",
        "tasks": [
            {"id": "fetch", "dependencies": [], "runtime": 2, "dynamic": False},
            {"id": "process", "dependencies": ["fetch"], "runtime": 3, "dynamic": True},
            {"id": "output", "dependencies": ["process"], "runtime": 1, "dynamic": False}
        ]
    }
    
    run_id = await engine.start_workflow(workflow)
    await engine.wait_for_completion(run_id)
    
    print(f"Workflow completed: {engine.get_status(run_id)}")
    engine.close()

asyncio.run(run_pipeline())
```

### Concurrent Versions
```python
async def run_multiple_versions():
    engine = WorkflowEngine("workflows.db", max_concurrency=8)
    
    # Start v1 and v2 simultaneously
    run_id_v1 = await engine.start_workflow(workflow_v1)
    run_id_v2 = await engine.start_workflow(workflow_v2)
    
    # Both execute concurrently
    await asyncio.gather(
        engine.wait_for_completion(run_id_v1),
        engine.wait_for_completion(run_id_v2)
    )
```

### Recovery After Crash
```python
async def handle_recovery():
    engine = WorkflowEngine("persistent.db")
    
    # Automatically restart interrupted workflows
    await engine.recover_workflows()
    
    # Continue normal operations
    print("All workflows recovered and restarted")
```

## Key Features

### Concurrency Control
- **Semaphore-based limiting**: Prevents resource exhaustion
- **Configurable limits**: Tune based on system capacity
- **Async execution**: Non-blocking task execution

### Fault Tolerance  
- **State persistence**: All workflow state in SQLite
- **Automatic recovery**: Restart interrupted workflows
- **Graceful failure**: Failed tasks don't crash entire workflow

### Version Management
- **Unique run IDs**: `{name}__{version}__{uuid}`
- **Isolation**: Versions don't interfere with each other
- **Concurrent execution**: Multiple versions run simultaneously

### Dynamic Expansion
- **Runtime task creation**: Tasks generate children based on results
- **Custom generators**: Register domain-specific task creation logic
- **Automatic dependency management**: Generated tasks properly linked

## Best Practices

1. **Keep tasks reasonably sized** (< 30 minutes runtime)
2. **Design for idempotency** where possible
3. **Use meaningful task IDs** for debugging
4. **Set appropriate concurrency limits** for your system
5. **Implement custom generators** for complex dynamic logic
6. **Monitor failed tasks** and investigate root causes
7. **Clean up old workflow runs** periodically

This engine provides production-ready workflow orchestration with the flexibility to handle complex, evolving task dependencies in real-world environments.