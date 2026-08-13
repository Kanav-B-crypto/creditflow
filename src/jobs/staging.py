"""
Staging paths for passing data between Airflow tasks.

Airflow tasks are separate processes - a DataFrame in one task doesn't
exist in the next. So each task writes Parquet and the next reads it.
Tasks pass paths, not data.
"""


import os
import shutil
from pathlib import Path

STAGING_ROOT = Path(os.getenv("STAGING_ROOT", "/opt/airflow/data/staging"))


def staging_dir(score_date: str) -> Path:
    """One folder per run date, so concurrent dates never collide."""
    path = STAGING_ROOT / score_date
    path.mkdir(parents=True, exist_ok=True)
    return path


def stage_path(score_date: str, name: str) -> str:
    return str(staging_dir(score_date) / f"{name}.parquet")


def write_stage(df, score_date: str, name: str) -> str:
    path = stage_path(score_date, name)
    # overwrite, so a retried task replaces its own output cleanly
    df.write.mode("overwrite").parquet(path)
    return path


def read_stage(spark, score_date: str, name: str):
    return spark.read.parquet(stage_path(score_date, name))


def clear_staging(score_date: str):
    """Delete intermediate files once they're safely in the mart."""
    path = STAGING_ROOT / score_date
    if path.exists():
        shutil.rmtree(path)