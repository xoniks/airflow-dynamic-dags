"""
🎓 EDUCATIONAL: Scheduled Multi-Config DAG - Pattern 2
===================================================

LEARNING OBJECTIVES:
- Scheduled execution with multiple configurations
- Dynamic task creation based on config selection
- Checkbox-driven parameter selection
- Production-ready scheduling patterns

This DAG solves the "30 separate DAGs" problem by dynamically creating tasks
based on user configuration. Perfect for production environments where you need
regular processing of multiple configurations.

CORE PROBLEM SOLVED:
Instead of: 30 separate scheduled DAGs (one per config)
Use this: 1 scheduled DAG that processes selected configs dynamically

KEY CONCEPTS:
1. Checkbox parameters for multi-selection
2. Scheduled execution (daily/weekly/etc.)
3. Dynamic task creation at runtime
4. Skip patterns for unselected configs
5. Visual feedback in Airflow UI
"""

from airflow import DAG
from airflow.decorators import task
from airflow.models.param import Param
from airflow.utils.trigger_rule import TriggerRule
from airflow.exceptions import AirflowSkipException
from datetime import datetime, timedelta
import json

# Import all utilities from our modules
from utils import (
    get_config_files,
    read_config_content,
    validate_config_content,
    get_config_path,
    execute_databricks_job,
    send_job_notification,
    # Settings
    DAG_OWNER,
    DAG_TAGS,
    DAG_RETRIES,
    DAG_RETRY_DELAY_MINUTES,
    INVALID_CONFIG_NAMES,
    VERBOSE_LOGGING,
)


def create_config_checkboxes():
    """
    🔥 KEY FUNCTION: Dynamic checkbox parameter generation
    
    This creates individual checkbox parameters for each discovered config file.
    Users can select which configs to process in each DAG run.
    
    EDUCATIONAL CONCEPTS:
    - Dynamic parameter generation
    - Multi-selection UI patterns
    - Default value management
    
    Returns:
        dict: Dictionary of Param objects for each config file
    """
    checkbox_params = {}
    config_files = get_config_files()
    
    # 🎓 EDUCATIONAL: Default to processing operations and marketing configs
    default_configs = ["operations.yaml", "marketing.yaml"]
    
    for config_file in config_files:
        # Create clean parameter name
        param_name = f"process_{config_file.replace('.yaml', '').replace('.yml', '').replace('-', '_')}"
        
        # Set default based on common production configs
        default_enabled = config_file in default_configs
        
        checkbox_params[param_name] = Param(
            default=default_enabled,
            type="boolean", 
            title=f"📄 Process {config_file}",
            description=f"Include {config_file} in this scheduled run",
        )
    
    return checkbox_params


# ============================================
# DAG CREATION - SCHEDULED PATTERN
# ============================================

# Create checkbox parameters
config_checkboxes = create_config_checkboxes()

# Default arguments for scheduled execution
default_args = {
    "owner": DAG_OWNER,
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "email_on_failure": False,  # Set to True for production alerting
    "email_on_retry": False,
    "retries": DAG_RETRIES,
    "retry_delay": timedelta(minutes=DAG_RETRY_DELAY_MINUTES),
}

# 🔥 KEY CONCEPT: Scheduled DAG with dynamic selection
dag = DAG(
    "scheduled_config_processor",
    default_args=default_args,
    description="🎓 EDUCATIONAL: Scheduled processing of selected configurations",
    # 🎯 PRODUCTION PATTERN: Scheduled execution
    schedule_interval="0 2 * * *",  # Daily at 2 AM (change as needed)
    # schedule_interval="0 2 * * MON",  # Weekly on Mondays
    # schedule_interval=None,  # Manual only (for testing)
    catchup=False,  # Don't run historical instances
    max_active_runs=1,  # Prevent overlapping runs
    params={
        # 🔥 KEY CONCEPT: Multiple config selection
        **config_checkboxes,  # Expand all checkbox parameters
        
        # Standard environment and safety parameters
        "environment": Param(
            default="prod",  # Production default since this is scheduled
            type="string",
            title="🌍 Environment",
            description="Target environment for scheduled processing",
            enum=["dev", "staging", "prod"],
        ),
        "dry_run": Param(
            default=False,  # Production execution by default
            type="boolean", 
            title="🔍 Dry Run Mode",
            description="Test mode - set to true for testing without real changes",
        ),
    },
    tags=DAG_TAGS + ["scheduled", "multi-config", "production-pattern"],
    render_template_as_native_obj=True,
)


with dag:

    @task
    def get_selected_configs(**context):
        """
        🎓 EDUCATIONAL: Determine which configs to process
        
        This task examines the checkbox parameters to determine which 
        configurations should be processed in this DAG run.
        
        LEARNING CONCEPTS:
        - Parameter processing and filtering
        - Dynamic task planning
        - Logging for visibility
        
        Returns:
            list: List of selected config files to process
        """
        params = context["params"]
        config_files = get_config_files()
        selected_configs = []
        
        print("\n" + "=" * 60)
        print("📋 SCHEDULED CONFIG SELECTION")
        print("=" * 60)
        print(f"🗓️  Scheduled run at: {context['ds']}")  # Date string
        
        # Check each config file's checkbox
        for config_file in config_files:
            param_name = f"process_{config_file.replace('.yaml', '').replace('.yml', '').replace('-', '_')}"
            
            if params.get(param_name, False):
                selected_configs.append(config_file)
                print(f"✅ Selected: {config_file}")
            else:
                print(f"⏭️  Skipped: {config_file}")
        
        if not selected_configs:
            print("\n❌ No configurations selected for processing!")
            print("💡 Tip: Check the checkboxes when triggering the DAG")
            # For scheduled runs, this might be intentional, so we don't fail
        
        print(f"\n📊 Summary: {len(selected_configs)} of {len(config_files)} configs selected")
        print("=" * 60)
        
        return selected_configs

    # 🔥 KEY CONCEPT: Create processing tasks for each config file
    def create_config_processor_task(config_file):
        """
        Factory function to create a processing task for a specific config file.
        This demonstrates the dynamic task creation pattern.
        """
        
        @task(task_id=f"process_{config_file.replace('.yaml', '').replace('.yml', '').replace('-', '_')}")
        def process_config_file(**context):
            """Process a specific configuration file"""
            
            # Get the list of selected configs from upstream task
            selected_configs = context["ti"].xcom_pull(task_ids="get_selected_configs")
            
            # Skip if this config wasn't selected
            if config_file not in selected_configs:
                print(f"⏭️ Config {config_file} not selected, skipping")
                raise AirflowSkipException(f"Config {config_file} not selected for processing")
            
            # Process the selected config
            environment = context["params"]["environment"]
            dry_run = context["params"]["dry_run"]
            
            print(f"\n🎯 PROCESSING: {config_file}")
            print("=" * 50)
            print(f"📅 Scheduled Date: {context['ds']}")
            print(f"🌍 Environment: {environment}")
            print(f"🔍 Dry Run: {dry_run}")
            
            # Read and validate config
            print(f"\n📖 Reading config: {config_file}")
            config_content = read_config_content(config_file)
            
            if not validate_config_content(config_content, config_file):
                if "error" in config_content:
                    raise ValueError(f"❌ Config error: {config_content['error']}")
            
            # Execute processing job
            job_params = {
                "config_path": get_config_path(config_file),
                "config_name": config_file.replace(".yaml", "").replace(".yml", ""),
                "environment": environment,
                "dry_run": str(dry_run).lower(),
                "scheduled_date": context['ds'],
                "run_id": context["run_id"],
            }
            
            print(f"\n🚀 Executing scheduled processing for: {config_file}")
            job_result = execute_databricks_job(job_params, context)
            
            # Send notifications
            send_job_notification(job_result, config_file)
            
            print(f"✅ Completed processing: {config_file}")
            
            return {
                "config_file": config_file,
                "environment": environment,
                "scheduled_date": context['ds'],
                "job_result": job_result,
            }
        
        return process_config_file

    # ============================================
    # DYNAMIC TASK GENERATION
    # ============================================
    
    # Get selected configs first
    selected_configs = get_selected_configs()
    
    # 🔥 KEY CONCEPT: Create individual tasks for each config file
    config_files = get_config_files()
    processing_tasks = []
    
    for config_file in config_files:
        task_func = create_config_processor_task(config_file)
        processing_tasks.append(task_func())
    
    @task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    def generate_summary_report(**context):
        """
        🎓 EDUCATIONAL: Generate daily processing summary
        
        This creates a comprehensive report of what was processed
        in this scheduled run, perfect for monitoring and debugging.
        """
        print("\n" + "=" * 70)
        print("📊 SCHEDULED PROCESSING SUMMARY")
        print("=" * 70)
        print(f"📅 Date: {context['ds']}")
        print(f"🏷️  Run ID: {context['dag_run'].run_id}")
        
        # Collect results from all processing tasks
        config_files = get_config_files()
        processed_count = 0
        skipped_count = 0
        failed_count = 0
        
        for config_file in config_files:
            task_id = f"process_{config_file.replace('.yaml', '').replace('.yml', '').replace('-', '_')}"
            
            try:
                result = context["ti"].xcom_pull(task_ids=task_id)
                if result:
                    processed_count += 1
                    status = result.get("job_result", {}).get("status", "UNKNOWN")
                    print(f"✅ {config_file}: {status}")
                    
                    if status != "SUCCESS":
                        failed_count += 1
                        
                else:
                    skipped_count += 1
                    print(f"⏭️  {config_file}: SKIPPED")
                    
            except Exception as e:
                print(f"❌ {config_file}: ERROR - {str(e)}")
                failed_count += 1
        
        print(f"\n📈 EXECUTION SUMMARY:")
        print(f"   📄 Total Configs Available: {len(config_files)}")
        print(f"   ✅ Successfully Processed: {processed_count - failed_count}")
        print(f"   ⏭️  Skipped: {skipped_count}")
        print(f"   ❌ Failed: {failed_count}")
        print(f"   📊 Success Rate: {((processed_count - failed_count) / len(config_files) * 100):.1f}%" if config_files else "N/A")
        
        print("\n🎯 NEXT SCHEDULED RUN:")
        print("   Tomorrow at 2:00 AM (modify schedule_interval to change)")
        print("=" * 70)
        
        return {
            "scheduled_date": context['ds'],
            "total_configs": len(config_files),
            "processed": processed_count,
            "skipped": skipped_count,
            "failed": failed_count,
            "success_rate": ((processed_count - failed_count) / len(config_files) * 100) if config_files else 0,
        }

    # ============================================
    # TASK DEPENDENCIES
    # ============================================
    
    # Set up the processing flow
    summary = generate_summary_report()
    
    # Dependencies: selection -> all processing tasks -> summary
    selected_configs >> processing_tasks >> summary