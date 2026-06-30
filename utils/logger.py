"""
Structured logger used across all pipeline jobs.
Outputs JSON so logs can be ingested by ELK / CloudWatch / Datadog.
"""
import sys
from loguru import logger


def get_logger(job_name: str):
    logger.remove()
    logger.add(
        sys.stdout,
        format=(
            '{{"time":"{time:YYYY-MM-DD HH:mm:ss}", '
            '"level":"{level}", '
            '"job":"{extra[job]}", '
            '"message":"{message}"}}'
        ),
        level="INFO",
    )
    return logger.bind(job=job_name)
