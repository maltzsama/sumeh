"""Results must not depend on how pandas stores strings (object, string, str).

pandas 3 infers the dedicated ``str`` dtype by default (missing values are
NaN); pandas 2 uses ``object``. The nullable ``string`` dtype uses ``pd.NA``.
Every variant has to give the same validation outcome.
"""

import pandas as pd
import pytest

from sumeh.core.rules.rule_definition import RuleDefinition
from sumeh.engines.pandas import validate

DTYPES = ["object", "string"]
if int(pd.__version__.split(".")[0]) >= 3:
    DTYPES.append("str")

VALUES = ["abc", None, "  ", "xyz", "nan", "None"]


def _failed(dtype, rule):
    df = pd.DataFrame({"s": pd.Series(VALUES, dtype=dtype)})
    good, bad = validate(df, [rule]).split()
    return sorted(bad.index.tolist()), len(good)


RULES = {
    "is_complete": RuleDefinition(field="s", check_type="is_complete"),
    "is_legit": RuleDefinition(field="s", check_type="is_legit"),
    "has_pattern": RuleDefinition(
        field="s", check_type="has_pattern", value=r"^[a-z]+$"
    ),
    "is_in": RuleDefinition(field="s", check_type="is_in", value=["abc", "xyz"]),
    "not_in": RuleDefinition(field="s", check_type="not_in", value=["abc"]),
}

# Missing values pass has_pattern/is_in/not_in (is_complete owns completeness);
# the literal strings "nan"/"None" are ordinary text.
EXPECTED = {
    "is_complete": [1],
    "is_legit": [1, 2],
    "has_pattern": [2, 5],
    "is_in": [2, 4, 5],
    "not_in": [0],
}


@pytest.mark.parametrize("dtype", DTYPES)
@pytest.mark.parametrize("name", list(RULES))
def test_string_dtype_results_identical(dtype, name):
    failed, n_good = _failed(dtype, RULES[name])
    assert failed == EXPECTED[name]
    assert n_good == len(VALUES) - len(EXPECTED[name])
