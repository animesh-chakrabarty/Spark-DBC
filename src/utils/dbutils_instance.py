from databricks.sdk import WorkspaceClient


def get_dbutils():
    workspace = WorkspaceClient(profile="animeshch.dev@gmail.com")
    return workspace.dbutils
