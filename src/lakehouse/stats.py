"""Reusable statistical helpers: Wilson score interval and a normal-approximation margin."""
from pyspark.sql import functions as F

from .constants import Z95


def _wilson_bounds(p, n, z):
    d = 1 + (z ** 2) / n
    centre = (p + (z ** 2) / (2 * n)) / d
    marge = z * F.sqrt(p * (1 - p) / n + (z ** 2) / (4 * n * n)) / d
    return centre - marge, centre + marge


def wilson_rate_ci(df, rate_col: str, n_col: str, z: float = Z95):
    """Add ic95_bas/ic95_haut (Wilson score interval) for an already-computed rate column."""
    p, n = F.col(rate_col), F.col(n_col)
    bas, haut = _wilson_bounds(p, n, z)
    return df.withColumn("ic95_bas", F.round(bas, 4)).withColumn("ic95_haut", F.round(haut, 4))


def wilson_count_ci(df, k_col: str, n_col: str, z: float = Z95, rate_col: str = "taux"):
    """Compute rate = k/n and its Wilson score interval from two count columns."""
    k, n = F.col(k_col), F.col(n_col)
    p = k / n
    bas, haut = _wilson_bounds(p, n, z)
    return (df.withColumn(rate_col, F.round(p, 4))
              .withColumn("ic95_bas", F.round(bas, 4))
              .withColumn("ic95_haut", F.round(haut, 4)))


def normal_mean_margin(df, std_col: str, n_col: str, z: float = Z95,
                        out_col: str = "marge95", decimals: int = 3):
    """Normal-approximation margin of error for a sample mean (not a proportion)."""
    marge = z * F.col(std_col) / F.sqrt(F.col(n_col))
    return df.withColumn(out_col, F.round(marge, decimals))
