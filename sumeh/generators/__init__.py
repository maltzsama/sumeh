# sumeh/generators/__init__.py
"""
SQL generators and utilities.

Provides:
    - SQLGenerator: DDL generation for config tables
    - transpile: SQL dialect conversion
"""

from sumeh.generators.ddl import SQLGenerator
from sumeh.generators.transpiler import transpile

__all__ = [
    "SQLGenerator",
    "transpile",
]
