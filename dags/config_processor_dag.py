"""
Config Processor DAG - Basic Version
=====================================

LEARNING OBJECTIVES:
- Understanding dynamic parameter generation in Airflow
- Using Param objects to create interactive UI elements  
- File-based configuration processing patterns
- Modular DAG design with utility functions
- Local vs production execution patterns

This DAG demonstrates fundamental concepts for configuration-driven data pipelines.
It automatically discovers YAML files and creates a dropdown selector in the Airflow UI.

EDUCATIONAL CONCEPTS COVERED:
1. Dynamic dropdown generation using get_config_files()
2. Parameter validation and error handling
3. Step-by-step processing workflow
4. Modular code organization
5. Logging and monitoring best practices
"""

from airflow import DAG
from airflow.decorators import task
from airflow.models.param import Param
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
    DAG_ID,
    DAG_OWNER,
    DAG_TAGS,
    DAG_RETRIES,
    DAG_RETRY_DELAY_MINUTES,
    INVALID_CONFIG_NAMES,
    VERBOSE_LOGGING,
)

# ============================================
# DAG DEFINITION
# ============================================

# Default arguments for the DAG
default_args = {
    "owner": DAG_OWNER,
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "email_on_failure": False,  # Simplified for education
    "email": [],
    "email_on_retry": False,
    "retries": DAG_RETRIES,
    "retry_delay": timedelta(minutes=DAG_RETRY_DELAY_MINUTES),
}

# ============================================
# DYNAMIC DAG CREATION - KEY LEARNING CONCEPT
# ============================================
# This DAG demonstrates how to create dynamic UI elements in Airflow.
# The dropdown options are populated automatically from files in the configs/ directory.

dag = DAG(
    DAG_ID,
    default_args=default_args,
    description="🎓 EDUCATIONAL: Process configuration files with dynamic dropdown selection",
    schedule_interval=None,  # Manual trigger only - perfect for learning/testing
    catchup=False,           # Don't run historical instances
    params={
        # 🔥 KEY CONCEPT: Dynamic dropdown generation
        # The enum parameter is populated by scanning the configs/ directory at DAG parse time
        "config_file": Param(
            default=get_config_files()[0] if get_config_files() else "none",
            type="string",
            title="📁 Config File",
            description="Select which configuration file to process (auto-discovered from configs/ directory)",
            enum=get_config_files(),  # 🎯 This creates the dropdown! Function called at parse time.
        ),
        
        # Standard environment selector - common pattern in data pipelines
        "environment": Param(
            default="dev",
            type="string", 
            title="🌍 Target Environment",
            description="Environment to deploy/process in (affects connection strings, etc.)",
            enum=["dev", "staging", "prod"],
        ),
        
        # Dry run toggle - essential for safe testing
        "dry_run": Param(
            default=False,
            type="boolean",
            title="🔍 Dry Run Mode",
            description="Test mode - processes config but doesn't make real changes",
        ),
    },
    tags=DAG_TAGS + ["📚-educational", "🔰-beginner-friendly"],
    render_template_as_native_obj=True,  # Enables proper parameter rendering
)

with dag:

    @task
    def process_config(**context):
        """
        🎓 EDUCATIONAL: Main configuration processing task
        
        KEY LEARNING CONCEPTS DEMONSTRATED:
        1. Accessing DAG run parameters via context
        2. Step-by-step data processing workflow
        3. Error handling and validation patterns
        4. Logging best practices for debugging
        5. Return values for downstream tasks (XComs)
        
        WORKFLOW STEPS:
        1. Parameter extraction and validation
        2. Configuration file reading and parsing
        3. Business logic execution (simulated or real)
        4. Results logging and notification
        """

        # ============================================
        # STEP 1: PARAMETER EXTRACTION
        # ============================================
        # 🔥 KEY CONCEPT: Accessing DAG run parameters
        # The 'context' dictionary contains all runtime information including user-selected parameters
        config_file = context["params"]["config_file"]    # User's dropdown selection
        environment = context["params"]["environment"]    # Target environment
        dry_run = context["params"]["dry_run"]            # Safety flag

        # Print header
        print("\n" + "=" * 60)
        print("📋 CONFIG PROCESSOR - EXECUTION STARTED")
        print("=" * 60)
        print(f"📄 Config File: {config_file}")
        print(f"🌍 Environment: {environment}")
        print(f"🔍 Dry Run: {dry_run}")
        print(f"⏰ Execution Time: {datetime.now()}")
        print(f"🏷️  Run ID: {context['dag_run'].run_id}")
        print("=" * 60)

        # ============================================
        # STEP 2: INPUT VALIDATION 
        # ============================================
        # 🔥 KEY CONCEPT: Always validate user inputs to prevent errors downstream
        if config_file in INVALID_CONFIG_NAMES:
            raise ValueError(f"❌ Invalid config selection: {config_file}")

        # ============================================
        # STEP 3: CONFIGURATION LOADING
        # ============================================
        # 🔥 KEY CONCEPT: Modular utility functions for reusable code
        # This function handles both local files and S3 (see utils/config_manager.py)
        print(f"\n📖 Reading config: {config_file}")
        config_content = read_config_content(config_file)

        # ============================================
        # STEP 4: CONTENT VALIDATION
        # ============================================
        # 🔥 KEY CONCEPT: Validate data structure before processing
        # Check for required fields, proper YAML format, etc.
        if not validate_config_content(config_content, config_file):
            if "error" in config_content:
                raise ValueError(f"❌ Failed to read config: {config_content['error']}")

        # Step 4: Display config content
        if VERBOSE_LOGGING:
            print("\n📄 Config Content:")
            print("-" * 40)
            print(json.dumps(config_content, indent=2)[:1000])  # Limit output
            if len(json.dumps(config_content)) > 1000:
                print("... (truncated)")
            print("-" * 40)

        # Step 5: Prepare job parameters
        job_params = {
            "config_path": get_config_path(config_file),
            "config_name": config_file.replace(".yaml", "").replace(".yml", ""),
            "environment": environment,
            "dry_run": str(dry_run).lower(),
            "run_id": context["run_id"],
            "dag_run_id": context["dag_run"].run_id,
            "execution_date": context["execution_date"].isoformat(),
        }

        # ============================================
        # STEP 6: JOB EXECUTION
        # ============================================
        # 🔥 KEY CONCEPT: Local development vs Production execution
        # This function simulates Databricks jobs locally, switches to real execution in production
        # (see utils/databricks_handler.py for implementation details)
        print(f"\n🚀 Executing job for config: {config_file}")
        job_result = execute_databricks_job(job_params, context)

        # ============================================
        # STEP 7: NOTIFICATIONS & MONITORING
        # ============================================
        # 🔥 KEY CONCEPT: Always notify stakeholders of job completion/failure
        # This supports Slack, email, and other notification channels
        send_job_notification(job_result, config_file)

        # Step 8: Final summary
        print("\n" + "=" * 60)
        print("📊 EXECUTION SUMMARY")
        print("=" * 60)
        print(f"✅ Config File Processed: {config_file}")
        print(f"📈 Status: {job_result.get('status', 'UNKNOWN')}")

        if "output" in job_result:
            print(f"📊 Metrics:")
            for key, value in job_result["output"].items():
                print(f"   - {key}: {value}")

        print("=" * 60 + "\n")

        return {
            "config_file": config_file,
            "environment": environment,
            "job_result": job_result,
        }

    # Execute the task
    process_config()
