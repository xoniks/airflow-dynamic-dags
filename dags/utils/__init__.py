"""
🎓 EDUCATIONAL: Utils package for Config Processor DAG  
Simple imports for clean DAG code - no relative imports!
"""

# Import configuration functions (with inline settings to avoid import issues)
from utils.config_manager import (
    get_config_files,
    read_config_content,
    validate_config_content,
    get_config_path,
)

# Import job execution functions  
from utils.databricks_handler import execute_databricks_job, send_job_notification

# Import settings directly
from utils.settings import (
    LOCAL_CONFIG_PATH,
    DAG_ID,
    DAG_OWNER,
    DAG_TAGS,
    DAG_RETRIES,
    DAG_RETRY_DELAY_MINUTES,
    INVALID_CONFIG_NAMES,
    REQUIRED_CONFIG_KEYS,
    VERBOSE_LOGGING,
)

# Make everything available
__all__ = [
    "get_config_files",
    "read_config_content", 
    "validate_config_content",
    "get_config_path",
    "execute_databricks_job",
    "send_job_notification",
    "LOCAL_CONFIG_PATH",
    "DAG_ID",
    "DAG_OWNER", 
    "DAG_TAGS",
    "DAG_RETRIES",
    "DAG_RETRY_DELAY_MINUTES",
    "INVALID_CONFIG_NAMES",
    "REQUIRED_CONFIG_KEYS",
    "VERBOSE_LOGGING",
]
