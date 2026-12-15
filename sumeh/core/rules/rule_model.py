"""Deprecated alias for :mod:`sumeh.core.rules.rule_definition`."""

import warnings

from sumeh.core.rules.rule_definition import RuleDefinition

__all__ = ["RuleDefinition"]

warnings.warn(
    "sumeh.core.rules.rule_model has moved to sumeh.core.rules.rule_definition "
    "and will be removed in a future major version.",
    DeprecationWarning,
    stacklevel=2,
)
