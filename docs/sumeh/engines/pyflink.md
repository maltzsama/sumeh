# PyFlink

`validate()` returns a `ValidatedFlinkTable`: the source columns plus
`_dq_errors`, an array with one entry per rule (`NULL` when the row passed it).
`split()` returns the rows that passed, with the original columns only, and the
rows that failed. Rules that PyFlink cannot run do not stop the pipeline: they
are named in a `UserWarning` and listed in `unsupported_rules` as
`(rule, reason)`.

::: sumeh.engines.pyflink
