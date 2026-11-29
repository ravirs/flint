"""Spark-inspired local batch execution engine (PRD 08). Not PySpark-compatible."""
from .engine import BroadcastTooLarge, ContractError, Dataset, Engine, JobError, check_reducer
from .tasks import TaskError

__all__ = ["BroadcastTooLarge", "ContractError", "Dataset", "Engine", "JobError", "TaskError", "check_reducer"]
