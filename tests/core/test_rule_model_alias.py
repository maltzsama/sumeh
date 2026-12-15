import importlib
import sys

import pytest


def test_rule_model_alias_warns_and_reexports():
    sys.modules.pop("sumeh.core.rules.rule_model", None)
    with pytest.warns(DeprecationWarning, match="rule_definition"):
        mod = importlib.import_module("sumeh.core.rules.rule_model")
    from sumeh.core.rules.rule_definition import RuleDefinition

    assert mod.RuleDefinition is RuleDefinition
