from databricks.sdk import WorkspaceClient

from src.utils.logger import setup_logger

logger = setup_logger("dbutils_instance")


def get_dbutils():
    logger.info("Initializing WorkspaceClient dbutils (profile: animeshch.dev@gmail.com)...")
    workspace = WorkspaceClient(profile="animeshch.dev@gmail.com")
    logger.info("WorkspaceClient dbutils initialized successfully.")
    return workspace.dbutils
