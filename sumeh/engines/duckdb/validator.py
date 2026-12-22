"""
DuckDB validated-frame wrapper.

Holds the pandas frame produced by the DuckDB engine (original columns plus a
``_dq_errors`` list-of-structs column) and splits it into good/bad rows.
"""

from typing import Tuple

import pandas as pd


class ValidatedDuckDBDataFrame:
    """Same contract as ValidatedPandasDataFrame, for the DuckDB engine."""

    def __init__(self, df: pd.DataFrame):
        self._df = df

    def split_by_errors(
        self, error_column: str = "_dq_errors"
    ) -> Tuple[pd.DataFrame, pd.DataFrame]:
        """
        Split into (good_df, bad_df); every row lands in exactly one.

        good_df drops the error column, bad_df keeps it.
        """
        if error_column not in self._df.columns:
            raise ValueError(f"Column '{error_column}' not found in DataFrame")

        # Keep the row mask boolean even when there are no errors to map.
        has_errors = (
            self._df[error_column]
            .map(lambda errs: errs is not None and len(errs) > 0)
            .astype(bool)
        )
        good_df = self._df[~has_errors].drop(columns=[error_column]).copy()
        bad_df = self._df[has_errors].copy()
        return good_df, bad_df

    def to_native(self) -> pd.DataFrame:
        """Return the underlying pandas DataFrame (with ``_dq_errors``)."""
        return self._df

    @property
    def columns(self):
        return self._df.columns

    @property
    def shape(self):
        return self._df.shape

    def __len__(self):
        return len(self._df)

    def __getitem__(self, key):
        return self._df[key]
