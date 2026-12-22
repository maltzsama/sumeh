# Dask

::: sumeh.engines.dask

## Object columns holding bool, Decimal or mixed values

Dask converts object columns to strings when it builds the frame (`dataframe.convert-string`, on by default), so a column of `bool` or `Decimal` values reaches Sumeh as text and numeric rules cannot see the real values. Sumeh cannot undo this. Build the frame with the option off:

```python
import dask
import dask.dataframe as dd
import pandas as pd
from decimal import Decimal
from sumeh import dask as sumeh_dask
from sumeh.core.rules.rule_definition import RuleDefinition

pdf = pd.DataFrame({"amount": [Decimal("1.1"), Decimal("2.5")]})

with dask.config.set({"dataframe.convert-string": False}):
    ddf = dd.from_pandas(pdf, npartitions=2)

report = sumeh_dask.validate(
    ddf, [RuleDefinition(field="amount", check_type="has_sum", value=3.6)]
)
```

Numeric rules (`is_equal` with a number, comparisons, `is_between`, `is_positive`, `is_negative`, `is_in_millions`, `is_in_billions`, `has_sum`, `has_mean`, `has_min`, `has_max`, `has_std`) on a string-typed Dask column return an `ERROR` that names this option, instead of a silently wrong result.

