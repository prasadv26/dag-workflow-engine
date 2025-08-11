"""
WorkflowEngine - DAG-based workflow execution with dynamic task generation.
"""

import asyncio
import json
import sqlite3
import uuid
from datetime import datetime
from typing import List, Dict, Optional, Callable


def timestamp():
    """Current UTC timestamp."""
    return datetime.utcnow().isoformat() + "Z"


class WorkflowEngine:
    """DAG-based workflow execution engine with persistence and recovery."""
    
    def __init__(self, db_path: str = "workflow.db", max_concurrency: int = 4):
        self.db_path = db_path
        self.max_concurrency = max_concurrency
        self.semaphore = asyncio.Semaphore(max_concurrency)
        self.db = sqlite3.connect(db_path, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.schedulers = {}  # active scheduler tasks
        self.dynamic_generators = {}  # custom task generators
        self._init_db()

    def _init_db(self):
        """Initialize database tables."""
        cursor = self.db.cursor()
        cursor.executescript("""
            CREATE TABLE IF NOT EXISTS workflow_runs (
                run_id TEXT PRIMARY KEY,
                name TEXT, version TEXT, status TEXT,
                created_at TEXT, completed_at TEXT
            );
            
            CREATE TABLE IF NOT EXISTS tasks (
                run_id TEXT, task_uid TEXT, task_id TEXT,
                dependencies TEXT, runtime REAL, is_dynamic INTEGER,
                status TEXT, created_at TEXT, started_at TEXT, 
                finished_at TEXT, error TEXT,
                PRIMARY KEY (run_id, task_uid)
            );
        """)
        self.db.commit()

    def close(self):
        """Close database connection."""
        try:
            self.db.close()
        except:
            pass

    def register_dynamic_generator(self, task_id: str, generator_func: Callable):
        """Register custom dynamic task generator."""
        self.dynamic_generators[task_id] = generator_func

    async def start_workflow(self, workflow: Dict) -> str:
        """Start new workflow execution."""
        run_id = f"{workflow['name']}__{workflow['version']}__{uuid.uuid4().hex[:8]}"
        
        # insert workflow run
        cursor = self.db.cursor()
        cursor.execute("""
            INSERT INTO workflow_runs (run_id, name, version, status, created_at)
            VALUES (?, ?, ?, ?, ?)
        """, (run_id, workflow['name'], workflow['version'], 'RUNNING', timestamp()))
        
        # insert initial tasks
        for task in workflow['tasks']:
            cursor.execute("""
                INSERT INTO tasks (run_id, task_uid, task_id, dependencies, runtime, 
                                 is_dynamic, status, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (run_id, task['id'], task['id'], json.dumps(task.get('dependencies', [])),
                  task.get('runtime', 1.0), int(task.get('dynamic', False)), 'PENDING', timestamp()))
        
        self.db.commit()
        
        # start scheduler
        self.schedulers[run_id] = asyncio.create_task(self._scheduler_loop(run_id))
        return run_id

    def prepare_workflow(self, workflow: Dict) -> str:
        """Prepare workflow without starting execution."""
        run_id = f"{workflow['name']}__{workflow['version']}__{uuid.uuid4().hex[:8]}"
        
        cursor = self.db.cursor()
        cursor.execute("""
            INSERT INTO workflow_runs (run_id, name, version, status, created_at)
            VALUES (?, ?, ?, ?, ?)
        """, (run_id, workflow['name'], workflow['version'], 'RUNNING', timestamp()))
        
        for task in workflow['tasks']:
            cursor.execute("""
                INSERT INTO tasks (run_id, task_uid, task_id, dependencies, runtime,
                                 is_dynamic, status, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (run_id, task['id'], task['id'], json.dumps(task.get('dependencies', [])),
                  task.get('runtime', 1.0), int(task.get('dynamic', False)), 'PENDING', timestamp()))
        
        self.db.commit()
        return run_id

    async def recover_workflows(self):
        """Recover and restart incomplete workflows."""
        cursor = self.db.cursor()
        
        # find incomplete runs
        cursor.execute("SELECT run_id FROM workflow_runs WHERE status = 'RUNNING'")
        incomplete_runs = [row['run_id'] for row in cursor.fetchall()]
        
        for run_id in incomplete_runs:
            # resert running tasks to pending
            cursor.execute(
                "UPDATE tasks SET status = 'PENDING' WHERE run_id = ? AND status = 'RUNNING'",
                (run_id,)
            )
            self.db.commit()
            
            # Restart scheduler
            if run_id not in self.schedulers or self.schedulers[run_id].done():
                self.schedulers[run_id] = asyncio.create_task(self._scheduler_loop(run_id))

    async def wait_for_completion(self, run_id: str, poll_interval: float = 0.5):
        """Wait for workflow completion."""
        while True:
            cursor = self.db.cursor()
            cursor.execute("SELECT status FROM workflow_runs WHERE run_id = ?", (run_id,))
            row = cursor.fetchone()
            if not row or row['status'] in ('SUCCESS', 'FAILED'):
                break
            await asyncio.sleep(poll_interval)

    def _get_ready_tasks(self, run_id: str) -> List[sqlite3.Row]:
        """Find tasks ready for execution (dependencies satisfied)."""
        cursor = self.db.cursor()
        cursor.execute("SELECT * FROM tasks WHERE run_id = ? AND status = 'PENDING'", (run_id,))
        pending = cursor.fetchall()
        
        ready = []
        for task in pending:
            deps = json.loads(task['dependencies'] or '[]')
            deps_satisfied = True
            
            for dep in deps:
                cursor.execute("""
                    SELECT status FROM tasks WHERE run_id = ? AND (task_uid = ? OR task_id = ?)
                """, (run_id, dep, dep))
                dep_row = cursor.fetchone()
                if not dep_row or dep_row['status'] != 'SUCCESS':
                    deps_satisfied = False
                    break
            
            if deps_satisfied:
                ready.append(task)
        
        return ready

    async def _scheduler_loop(self, run_id: str):
        """Main scheduler loop for workflow execution."""
        print(f"[{timestamp()}] Scheduler started: {run_id}")
        
        try:
            while True:
                cursor = self.db.cursor()
                
                # check if wf is complete
                cursor.execute("""
                    SELECT COUNT(*) as incomplete FROM tasks 
                    WHERE run_id = ? AND status NOT IN ('SUCCESS', 'FAILED')
                """, (run_id,))
                
                if cursor.fetchone()['incomplete'] == 0:
                    # determine final status
                    cursor.execute("SELECT COUNT(*) as failed FROM tasks WHERE run_id = ? AND status = 'FAILED'", (run_id,))
                    final_status = 'FAILED' if cursor.fetchone()['failed'] > 0 else 'SUCCESS'
                    
                    cursor.execute("""
                        UPDATE workflow_runs SET status = ?, completed_at = ? WHERE run_id = ?
                    """, (final_status, timestamp(), run_id))
                    self.db.commit()
                    
                    print(f"[{timestamp()}] Workflow {run_id} completed: {final_status}")
                    return

                # schedule ready tasks
                ready_tasks = self._get_ready_tasks(run_id)
                for task in ready_tasks:
                    if self.semaphore.locked() and self.semaphore._value == 0:
                        break
                    asyncio.create_task(self._execute_task(run_id, task))

                await asyncio.sleep(0.1)
                
        except Exception as e:
            print(f"[{timestamp()}] Scheduler error {run_id}: {e}")
            cursor = self.db.cursor()
            cursor.execute("UPDATE workflow_runs SET status = 'FAILED' WHERE run_id = ?", (run_id,))
            self.db.commit()

    async def _execute_task(self, run_id: str, task_row: sqlite3.Row):
        """Execute single task with concurrency control."""
        task_uid = task_row['task_uid']
        task_id = task_row['task_id']
        runtime = task_row['runtime'] or 1.0
        is_dynamic = bool(task_row['is_dynamic'])

        async with self.semaphore:
            cursor = self.db.cursor()
            
            # mark as running
            cursor.execute("""
                UPDATE tasks SET status = 'RUNNING', started_at = ? 
                WHERE run_id = ? AND task_uid = ?
            """, (timestamp(), run_id, task_uid))
            self.db.commit()
            
            print(f"[{timestamp()}] Running {task_uid} (runtime: {runtime}s)")
            
            try:
                # simulate task execution
                await asyncio.sleep(runtime)
                
                # handle dynamic task generation
                if is_dynamic:
                    dynamic_tasks = self._generate_dynamic_tasks(task_row)
                    for dtask in dynamic_tasks:
                        dynamic_uid = f"{dtask['id']}__{uuid.uuid4().hex[:6]}"
                        deps = dtask.get('dependencies', [task_uid])
                        
                        cursor.execute("""
                            INSERT INTO tasks (run_id, task_uid, task_id, dependencies, 
                                             runtime, is_dynamic, status, created_at)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        """, (run_id, dynamic_uid, dtask['id'], json.dumps(deps),
                              dtask.get('runtime', 1.0), int(dtask.get('dynamic', False)), 
                              'PENDING', timestamp()))
                        
                        print(f"[{timestamp()}] Generated dynamic task: {dynamic_uid}")
                
                # mark as successful
                cursor.execute("""
                    UPDATE tasks SET status = 'SUCCESS', finished_at = ? 
                    WHERE run_id = ? AND task_uid = ?
                """, (timestamp(), run_id, task_uid))
                self.db.commit()
                
                print(f"[{timestamp()}] Completed {task_uid}")
                
            except Exception as e:
                cursor.execute("""
                    UPDATE tasks SET status = 'FAILED', finished_at = ?, error = ? 
                    WHERE run_id = ? AND task_uid = ?
                """, (timestamp(), str(e), run_id, task_uid))
                self.db.commit()
                
                print(f"[{timestamp()}] Failed {task_uid}: {e}")

    def _generate_dynamic_tasks(self, task_row: sqlite3.Row) -> List[Dict]:
        """Generate dynamic tasks for completed task."""
        task_id = task_row['task_id']
        task_uid = task_row['task_uid']
        is_dynamic = bool(task_row['is_dynamic'])

        # chcck for a registered custom generator
        if task_id in self.dynamic_generators:
            return self.dynamic_generators[task_id](task_row)

        # default behavior for any dynamic task
        if is_dynamic:
            return [
                {"id": f"{task_id}_child_1", "dependencies": [task_uid], "runtime": 1, "dynamic": False},
                {"id": f"{task_id}_child_2", "dependencies": [task_uid], "runtime": 1, "dynamic": False},
            ]
    
        return []


    # query methods
    def get_runs(self) -> List[sqlite3.Row]:
        """Get all workflow runs."""
        cursor = self.db.cursor()
        cursor.execute("SELECT * FROM workflow_runs ORDER BY created_at DESC")
        return cursor.fetchall()

    def get_tasks(self, run_id: str) -> List[sqlite3.Row]:
        """Get tasks for specific run."""
        cursor = self.db.cursor()
        cursor.execute("SELECT * FROM tasks WHERE run_id = ? ORDER BY created_at ASC", (run_id,))
        return cursor.fetchall()

    def get_status(self, run_id: str) -> Optional[str]:
        """Get run status."""
        cursor = self.db.cursor()
        cursor.execute("SELECT status FROM workflow_runs WHERE run_id = ?", (run_id,))
        row = cursor.fetchone()
        return row['status'] if row else None