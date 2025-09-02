"""
🎓 EDUCATIONAL: Simple Configuration Settings
==========================================

LEARNING OBJECTIVES:
- Centralized configuration management
- Configuration-driven DAG design
- Clean separation of settings

This demonstrates the core concepts without production complexity.
Perfect for learning dynamic DAG patterns.

KEY CONCEPTS:
1. Single source of truth for configuration
2. Clear, readable settings
3. Educational focus over production complexity
"""

# ============================================
# BASIC SETTINGS - KEEP IT SIMPLE!
# ============================================

# Local configuration path (inside Docker container)
LOCAL_CONFIG_PATH = "/opt/airflow/configs"

# ============================================
# DAG SETTINGS  
# ============================================
# 🎓 EDUCATIONAL: Centralized DAG configuration

# Basic DAG identification
DAG_ID = "config_processor"                          # Unique identifier in Airflow
DAG_OWNER = "data-team"                             # Owner for notifications/permissions
DAG_TAGS = ["educational", "dynamic-dags"]          # UI filtering and organization

# 🔥 KEY CONCEPT: Retry configuration for resilient pipelines
DAG_RETRIES = 1                    # How many times to retry failed tasks
DAG_RETRY_DELAY_MINUTES = 5        # Wait time between retries

# ============================================
# VALIDATION SETTINGS
# ============================================
# List of invalid config file names that should be rejected
INVALID_CONFIG_NAMES = [
    "no-configs-found.yaml",
    "error-reading-configs.yaml", 
    "config-directory-not-found.yaml",
    "none",
]

# Required keys that must exist in every config file
REQUIRED_CONFIG_KEYS = ["name", "version"]

# ============================================
# LOGGING SETTINGS
# ============================================
VERBOSE_LOGGING = True  # Detailed logs for educational purposes