"""
Data loading utilities for CLI and programmatic use.

Supports: CSV, Parquet, JSON, Excel
"""

from pathlib import Path
from typing import Any

_PARQUET_SUFFIXES = (".parquet", ".pq")
_JSON_SUFFIX = ".json"
_JSON_LINES_SUFFIXES = (".jsonl", ".ndjson")
_JSON_SUFFIXES = (_JSON_SUFFIX, *_JSON_LINES_SUFFIXES)
_EXCEL_SUFFIXES = (".xlsx", ".xls")


def _load_pandas(filepath: Path, suffix: str) -> Any:
    import pandas as pd

    if suffix == ".csv":
        return pd.read_csv(filepath)
    if suffix in _PARQUET_SUFFIXES:
        return pd.read_parquet(filepath)
    if suffix in _JSON_SUFFIXES:
        return pd.read_json(filepath, lines=(suffix in _JSON_LINES_SUFFIXES))
    if suffix in _EXCEL_SUFFIXES:
        return pd.read_excel(filepath)
    raise ValueError(f"Unsupported file type: {suffix}")


def _load_polars(filepath: Path, suffix: str) -> Any:
    import polars as pl

    if suffix == ".csv":
        return pl.read_csv(filepath)
    if suffix in _PARQUET_SUFFIXES:
        return pl.read_parquet(filepath)
    if suffix == _JSON_SUFFIX:
        return pl.read_json(filepath)
    if suffix in _JSON_LINES_SUFFIXES:
        return pl.read_ndjson(filepath)
    if suffix in _EXCEL_SUFFIXES:
        return pl.read_excel(filepath)
    raise ValueError(f"Unsupported file type: {suffix}")


def _load_dask(filepath: Path, suffix: str) -> Any:
    import dask.dataframe as dd

    if suffix == ".csv":
        return dd.read_csv(filepath)
    if suffix in _PARQUET_SUFFIXES:
        return dd.read_parquet(filepath)
    if suffix in _JSON_SUFFIXES:
        return dd.read_json(filepath, lines=(suffix != _JSON_SUFFIX))
    raise ValueError(f"Dask doesn't support {suffix}")


def _load_pyspark(filepath: Path, suffix: str) -> Any:
    spark = _get_spark()

    if suffix == ".csv":
        return spark.read.csv(str(filepath), header=True, inferSchema=True)
    if suffix in _PARQUET_SUFFIXES:
        return spark.read.parquet(str(filepath))
    if suffix == _JSON_SUFFIX:
        return spark.read.option("multiLine", True).json(str(filepath))
    if suffix in _JSON_LINES_SUFFIXES:
        return spark.read.json(str(filepath))
    raise ValueError(f"PySpark doesn't support {suffix}")


# DuckDB queries a pandas DataFrame in-process
_LOADERS = {
    "pandas": _load_pandas,
    "duckdb": _load_pandas,
    "polars": _load_polars,
    "dask": _load_dask,
    "pyspark": _load_pyspark,
}


def load_data(filepath: str | Path, engine: str = "pandas") -> Any:
    """
    Load data file into DataFrame.

    Supports:
        - CSV (.csv)
        - Parquet (.parquet, .pq)
        - JSON (.json, .jsonl, .ndjson)
        - Excel (.xlsx, .xls)

    Args:
        filepath: Path to data file
        engine: DataFrame engine ('pandas', 'polars', 'dask', 'duckdb', 'pyspark').
            'duckdb' loads a pandas DataFrame (DuckDB queries it in-process).

    Returns:
        DataFrame (engine-specific type)

    Example:
        >>> df = load_data("data.csv", engine="pandas")
        >>> df = load_data("data.parquet", engine="polars")
    """
    filepath = Path(filepath)

    if not filepath.exists():
        raise FileNotFoundError(f"File not found: {filepath}")

    loader = _LOADERS.get(engine)
    if loader is None:
        raise ValueError(f"Unknown engine: {engine}")
    return loader(filepath, filepath.suffix.lower())


def _get_spark():
    import os

    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.master(os.environ.get("SUMEH_SPARK_MASTER", "local[*]"))
        .appName("sumeh")
        .getOrCreate()
    )


def _spark_stringify_complex(df: Any) -> Any:
    """CSV cannot hold arrays/structs: render them as JSON strings."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import ArrayType, MapType, StructType

    from sumeh.engines.pyspark.dataframe import column

    for field in df.schema.fields:
        if isinstance(field.dataType, (ArrayType, MapType, StructType)):
            df = df.withColumn(field.name, F.to_json(column(field.name)))
    return df


def _save_pandas(df: Any, filepath: Path, suffix: str) -> None:
    if suffix == ".csv":
        df.to_csv(filepath, index=False)
    elif suffix in _PARQUET_SUFFIXES:
        df.to_parquet(filepath, index=False)
    elif suffix == _JSON_SUFFIX:
        df.to_json(filepath, orient="records")
    elif suffix in _JSON_LINES_SUFFIXES:
        df.to_json(filepath, orient="records", lines=True)
    elif suffix in _EXCEL_SUFFIXES:
        df.to_excel(filepath, index=False)
    else:
        raise ValueError(f"Unsupported file type for pandas: {suffix}")


def _save_polars(df: Any, filepath: Path, suffix: str) -> None:
    if suffix == ".csv":
        df.write_csv(filepath)
    elif suffix in _PARQUET_SUFFIXES:
        df.write_parquet(filepath)
    elif suffix == _JSON_SUFFIX:
        df.write_json(filepath)
    elif suffix in _JSON_LINES_SUFFIXES:
        df.write_ndjson(filepath)
    elif suffix in _EXCEL_SUFFIXES:
        df.write_excel(filepath)
    else:
        raise ValueError(f"Unsupported file type for polars: {suffix}")


def _save_dask(df: Any, filepath: Path, suffix: str) -> None:
    if suffix == ".csv":
        df.to_csv(filepath, index=False, single_file=True)
    elif suffix in _PARQUET_SUFFIXES:
        df.to_parquet(filepath)
    else:
        raise ValueError(f"Dask doesn't support saving {suffix}")


def _save_pyspark(df: Any, filepath: Path, suffix: str) -> None:
    target = str(filepath)
    if suffix == ".csv":
        _spark_stringify_complex(df).write.mode("overwrite").option("header", True).csv(
            target
        )
    elif suffix in _PARQUET_SUFFIXES:
        df.write.mode("overwrite").parquet(target)
    elif suffix in _JSON_SUFFIXES:
        df.write.mode("overwrite").json(target)
    else:
        raise ValueError(f"PySpark doesn't support saving {suffix}")


_SAVERS = {
    "pandas": _save_pandas,
    "duckdb": _save_pandas,
    "polars": _save_polars,
    "dask": _save_dask,
    "pyspark": _save_pyspark,
}


def save_data(df: Any, filepath: str | Path, engine: str = "pandas"):
    """
    Save DataFrame to file.

    Args:
        df: DataFrame to save
        filepath: Output path
        engine: DataFrame engine
    """
    filepath = Path(filepath)
    saver = _SAVERS.get(engine)
    if saver is None:
        raise ValueError(f"Unknown engine: {engine}")
    saver(df, filepath, filepath.suffix.lower())
