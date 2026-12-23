"""
Ray Data Engine - ML/AI Data Quality Validation.

Ray Data is the distributed data processing library for Ray ecosystem.
Designed for ML/AI workloads, with a Python-first API.

⚠️  ROW-LEVEL ONLY (No Aggregations)
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Ray Data focuses on map/filter operations for ML pipelines.
Like PyFlink, we support row-level validations only.

"""

from sumeh.engines.ray.engine import validate

CAPABILITIES = {
    "schema_validation": True,
    "profiling": False,  # DataProfiler raises NotImplementedError
    "aggregation_analyzers": True,
    "bifurcation": False,  # report has no df_validated; split() unsupported
    "streaming": True,  # Supports both batch and streaming
}

__all__ = ["validate", "CAPABILITIES"]
