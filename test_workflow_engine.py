#!/usr/bin/env python3
"""
Fixed test script that works with the updated _generate_dynamic_tasks logic
"""

import asyncio
import sys
import os
from workflow_engine import WorkflowEngine


async def test_basic_workflow():
    """Test basic workflow execution."""
    print("\n=== Test: Basic Workflow ===")
    
    engine = WorkflowEngine(db_path="test_basic.db", max_concurrency=2)
    
    # Simple workflow
    workflow = {
        "name": "simple_test",
        "version": "v1",
        "tasks": [
            {"id": "task_a", "dependencies": [], "runtime": 1.0, "dynamic": False},
            {"id": "task_b", "dependencies": ["task_a"], "runtime": 1.0, "dynamic": False}
        ]
    }
    
    try:
        run_id = await engine.start_workflow(workflow)
        print(f"Started workflow: {run_id}")
        
        await engine.wait_for_completion(run_id)
        
        final_status = engine.get_status(run_id)
        print(f"Final status: {final_status}")
        
        if final_status == "SUCCESS":
            print("✅ Basic workflow test passed")
        else:
            print("❌ Basic workflow test failed")
        
        return final_status == "SUCCESS"
        
    finally:
        engine.close()


async def test_dynamic_tasks():
    """Test dynamic task generation with NEW default behavior."""
    print("\n=== Test: Dynamic Task Generation (Default Behavior) ===")
    
    engine = WorkflowEngine(db_path="test_dynamic_default.db", max_concurrency=2)
    
    # Test the NEW default dynamic behavior
    workflow = {
        "name": "data_pipeline",
        "version": "v1",
        "tasks": [
            {"id": "fetch_data", "dependencies": [], "runtime": 2.0, "dynamic": False},
            {"id": "clean_data", "dependencies": ["fetch_data"], "runtime": 1.0, "dynamic": True},
            {"id": "log_result", "dependencies": ["clean_data"], "runtime": 1.0, "dynamic": False}
        ]
    }
    
    try:
        run_id = await engine.start_workflow(workflow)
        await engine.wait_for_completion(run_id)
        
        tasks = engine.get_tasks(run_id)
        initial_tasks = len([t for t in tasks if t['task_id'] in ['fetch_data', 'clean_data', 'log_result']])
        
        # Look for the NEW default pattern: {task_id}_child_1, {task_id}_child_2
        dynamic_tasks = [t for t in tasks if 'clean_data_child_' in t['task_id']]
        
        print(f"Initial tasks: {initial_tasks}")
        print(f"Dynamic tasks generated: {len(dynamic_tasks)}")
        
        # Check if we got the expected dynamic tasks
        child_1_found = any('clean_data_child_1' in t['task_id'] for t in dynamic_tasks)
        child_2_found = any('clean_data_child_2' in t['task_id'] for t in dynamic_tasks)
        
        if len(dynamic_tasks) == 2 and child_1_found and child_2_found:
            print("✅ Dynamic task generation test passed")
            return True
        else:
            print(f"❌ Dynamic task generation failed: Expected 2 child tasks, got {len(dynamic_tasks)}")
            print("Generated tasks:")
            for t in dynamic_tasks:
                print(f"  - {t['task_id']} (status: {t['status']})")
            return False
        
    finally:
        engine.close()


async def test_custom_generator():
    """Test custom generator for requirements compliance."""
    print("\n=== Test: Custom Generator (Requirements Compliance) ===")
    
    engine = WorkflowEngine(db_path="test_custom.db", max_concurrency=2)
    
    # Register custom generator that matches the original requirements
    def requirements_generator(task_row):
        """Generator that matches the original requirements exactly."""
        return [
            {"id": "validate_1", "dependencies": [task_row['task_uid']], "runtime": 1, "dynamic": False},
            {"id": "validate_2", "dependencies": [task_row['task_uid']], "runtime": 1, "dynamic": False}
        ]
    
    engine.register_dynamic_generator("clean_data", requirements_generator)
    
    # Original requirements workflow
    workflow = {
        "name": "data_pipeline",
        "version": "v1",
        "tasks": [
            {"id": "fetch_data", "dependencies": [], "runtime": 2, "dynamic": False},
            {"id": "clean_data", "dependencies": ["fetch_data"], "runtime": 1, "dynamic": True},
            {"id": "log_result", "dependencies": ["clean_data"], "runtime": 1, "dynamic": False}
        ]
    }
    
    try:
        run_id = await engine.start_workflow(workflow)
        await engine.wait_for_completion(run_id)
        
        tasks = engine.get_tasks(run_id)
        
        # Look for the custom generated tasks
        validate_tasks = [t for t in tasks if t['task_id'] in ['validate_1', 'validate_2']]
        
        print(f"Custom generated tasks: {len(validate_tasks)}")
        
        if len(validate_tasks) == 2:
            validate_1_found = any(t['task_id'] == 'validate_1' for t in validate_tasks)
            validate_2_found = any(t['task_id'] == 'validate_2' for t in validate_tasks)
            
            if validate_1_found and validate_2_found:
                print("✅ Custom generator test passed (matches requirements)")
                return True
        
        print(f"❌ Custom generator failed: Expected validate_1 and validate_2")
        print("Generated tasks:")
        for t in tasks:
            if t['task_id'] not in ['fetch_data', 'clean_data', 'log_result']:
                print(f"  - {t['task_id']} (status: {t['status']})")
        return False
        
    finally:
        engine.close()


async def test_concurrent_versions():
    """Test concurrent execution of different versions."""
    print("\n=== Test: Concurrent Versions ===")
    
    engine = WorkflowEngine(db_path="test_concurrent.db", max_concurrency=4)
    
    # Version 1 - uses default dynamic behavior
    workflow_v1 = {
        "name": "data_pipeline",
        "version": "v1",
        "tasks": [
            {"id": "fetch_data", "dependencies": [], "runtime": 2.0, "dynamic": False},
            {"id": "clean_data", "dependencies": ["fetch_data"], "runtime": 1.0, "dynamic": True},
            {"id": "log_result", "dependencies": ["clean_data"], "runtime": 1.0, "dynamic": False}
        ]
    }
    
    # Version 2 - different structure
    workflow_v2 = {
        "name": "data_pipeline", 
        "version": "v2",
        "tasks": [
            {"id": "fetch_data", "dependencies": [], "runtime": 1.5, "dynamic": False},
            {"id": "clean_data_v2", "dependencies": ["fetch_data"], "runtime": 2.0, "dynamic": True},
            {"id": "log_result_v2", "dependencies": ["clean_data_v2"], "runtime": 0.5, "dynamic": False}
        ]
    }
    
    try:
        # Start both versions concurrently
        run_id_v1 = await engine.start_workflow(workflow_v1)
        run_id_v2 = await engine.start_workflow(workflow_v2)
        
        print("Started concurrent versions:")
        print(f"  V1: {run_id_v1}")
        print(f"  V2: {run_id_v2}")
        
        # Wait for both to complete
        await engine.wait_for_completion(run_id_v1)
        await engine.wait_for_completion(run_id_v2)
        
        status_v1 = engine.get_status(run_id_v1)
        status_v2 = engine.get_status(run_id_v2)
        
        print(f"V1 status: {status_v1}")
        print(f"V2 status: {status_v2}")
        
        if status_v1 == "SUCCESS" and status_v2 == "SUCCESS":
            print("✅ Concurrent versions test passed")
            return True
        else:
            print("❌ Concurrent versions test failed")
            return False
        
    finally:
        engine.close()


async def test_crash_recovery():
    """Test crash recovery."""
    print("\n=== Test: Crash Recovery ===")
    
    # Phase 1: Prepare workflow
    engine1 = WorkflowEngine(db_path="test_recovery.db", max_concurrency=2)
    
    workflow = {
        "name": "data_pipeline",
        "version": "v1",
        "tasks": [
            {"id": "fetch_data", "dependencies": [], "runtime": 2.0, "dynamic": False},
            {"id": "clean_data", "dependencies": ["fetch_data"], "runtime": 1.0, "dynamic": True},
            {"id": "log_result", "dependencies": ["clean_data"], "runtime": 1.0, "dynamic": False}
        ]
    }
    
    try:
        # Prepare but don't start scheduler
        run_id = engine1.prepare_workflow(workflow)
        print(f"Prepared workflow: {run_id}")
        
        initial_status = engine1.get_status(run_id)
        print(f"Status before recovery: {initial_status}")
        
    finally:
        engine1.close()
    
    # Phase 2: Recover
    engine2 = WorkflowEngine(db_path="test_recovery.db", max_concurrency=2)
    
    try:
        # Recover and run
        await engine2.recover_workflows()
        await engine2.wait_for_completion(run_id)
        
        final_status = engine2.get_status(run_id)
        print(f"Status after recovery: {final_status}")
        
        if final_status == "SUCCESS":
            print("✅ Crash recovery test passed")
            return True
        else:
            print("❌ Crash recovery test failed")
            return False
        
    finally:
        engine2.close()


async def main():
    """Run all tests with the updated logic."""
    print("🧪 Running All Tests (Updated for New Dynamic Logic)")
    
    test_results = []
    
    # Run all tests
    test_results.append(await test_basic_workflow())
    test_results.append(await test_dynamic_tasks())
    test_results.append(await test_custom_generator())
    test_results.append(await test_concurrent_versions())
    test_results.append(await test_crash_recovery())
    
    # Summary
    passed = sum(test_results)
    total = len(test_results)
    
    print(f"\n🎯 Test Results: {passed} passed, {total - passed} failed")
    
    if passed == total:
        print("🎉 All tests passed!")
        return True
    else:
        print("⚠️  Some tests failed")
        return False


if __name__ == "__main__":
    success = asyncio.run(main())
    sys.exit(0 if success else 1)