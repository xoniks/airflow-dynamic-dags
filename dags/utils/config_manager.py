"""
🎓 EDUCATIONAL: Simple Configuration Management Module
================================================

LEARNING OBJECTIVES:
- File discovery and dynamic loading
- Error handling in data pipelines
- YAML configuration processing
- Clean, readable code structure

This demonstrates configuration file management without production complexity.
Perfect for learning dynamic DAG patterns.

KEY CONCEPTS:
1. Dynamic file discovery for UI generation
2. Error handling with graceful fallbacks
3. YAML processing and validation
4. Clean separation of concerns
"""

import os
import json
import yaml
from typing import List, Dict, Any

# 🎓 EDUCATIONAL: Import settings directly to keep it simple
from utils.settings import LOCAL_CONFIG_PATH, INVALID_CONFIG_NAMES, REQUIRED_CONFIG_KEYS, VERBOSE_LOGGING


def get_config_files() -> List[str]:
    """
    🔥 KEY FUNCTION: Dynamic configuration file discovery
    
    This function is the heart of the dynamic DAG functionality!
    It's called at DAG parse time to populate the dropdown menu in Airflow UI.
    
    EDUCATIONAL CONCEPTS:
    - Parse-time vs runtime execution
    - Return values used for UI generation
    - File system operations
    - Error handling patterns

    Returns:
        List[str]: List of config file names for dropdown selection
                  (automatically populates the Airflow UI dropdown!)
    """
    try:
        # 🔥 KEY CONCEPT: Always validate paths exist before accessing
        if not os.path.exists(LOCAL_CONFIG_PATH):
            print(f"❌ Config directory not found: {LOCAL_CONFIG_PATH}")
            return ["config-directory-not-found.yaml"]  # Graceful degradation

        # 🎓 EDUCATIONAL: List comprehension with file filtering
        files = [
            f for f in os.listdir(LOCAL_CONFIG_PATH) 
            if f.endswith((".yaml", ".yml"))  # Only YAML configuration files
        ]

        if VERBOSE_LOGGING:
            print(f"✅ Found {len(files)} config files locally: {files}")

        # 🔥 KEY CONCEPT: Provide meaningful fallbacks for empty results
        return files if files else ["no-configs-found.yaml"]

    except Exception as e:
        # 🎓 EDUCATIONAL: Never let errors crash the DAG parse process
        print(f"❌ Error reading local configs: {e}")
        return ["error-reading-configs.yaml"]  # Error-specific fallback


def read_config_content(config_file: str) -> Dict[str, Any]:
    """
    🎓 EDUCATIONAL: Configuration file reading with error handling
    
    This function demonstrates safe YAML processing with comprehensive error handling.
    
    LEARNING CONCEPTS:
    - File I/O operations
    - YAML parsing with error handling
    - Defensive programming patterns
    - Meaningful error messages

    Args:
        config_file: Name of the config file to read

    Returns:
        Dict[str, Any]: Parsed YAML content as dictionary
    """
    file_path = os.path.join(LOCAL_CONFIG_PATH, config_file)

    try:
        with open(file_path, "r") as f:
            content = yaml.safe_load(f)

        # Handle empty files
        if content is None:
            print(f"⚠️ Config file is empty: {file_path}")
            return {"error": f"Empty file: {config_file}"}

        if VERBOSE_LOGGING:
            print(f"✅ Successfully read config from: {file_path}")

        return content

    except FileNotFoundError:
        print(f"❌ Config file not found: {file_path}")
        return {"error": f"File not found: {config_file}"}
    except yaml.YAMLError as e:
        print(f"❌ YAML parsing error in {config_file}: {e}")
        return {"error": f"YAML parsing error: {str(e)}"}
    except Exception as e:
        print(f"❌ Error reading config file {config_file}: {e}")
        return {"error": str(e)}


def validate_config_content(config_content: Dict[str, Any], config_file: str) -> bool:
    """
    🎓 EDUCATIONAL: Configuration validation patterns
    
    This demonstrates how to validate configuration data before processing.
    
    LEARNING CONCEPTS:
    - Data validation strategies
    - Required field checking  
    - Error vs warning handling
    - Logging for debugging

    Args:
        config_content: Parsed config dictionary
        config_file: Name of the config file (for logging)

    Returns:
        bool: True if valid, False otherwise
    """
    # Handle None or empty config
    if config_content is None:
        print(f"❌ Config validation failed - Config content is None for '{config_file}'")
        return False

    # Check for error in content
    if isinstance(config_content, dict) and "error" in config_content:
        print(f"❌ Config validation failed - Error in content: {config_content['error']}")
        return False

    # Check for required keys
    missing_keys = []
    for key in REQUIRED_CONFIG_KEYS:
        if key not in config_content:
            missing_keys.append(key)

    if missing_keys:
        print(f"⚠️ Config '{config_file}' missing required keys: {missing_keys}")
        # For educational purposes, we warn but don't fail
        # return False  # Uncomment to fail on missing keys

    if VERBOSE_LOGGING:
        print(f"✅ Config validation passed for '{config_file}'")
        print(f"   Found keys: {list(config_content.keys())}")

    return True


def get_config_path(config_file: str) -> str:
    """
    🎓 EDUCATIONAL: Path construction helper
    
    Simple utility function to build full config file paths.
    
    Args:
        config_file: Name of the config file

    Returns:
        str: Full path to the config file
    """
    return f"local://{LOCAL_CONFIG_PATH}/{config_file}"