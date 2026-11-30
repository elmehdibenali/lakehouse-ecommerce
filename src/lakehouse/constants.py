"""Shared business constants used across the Silver and Gold layers."""
from pyspark.sql import functions as F

# Normal quantile for a 95% two-sided confidence interval.
Z95 = 1.96

# Silver: an order "shipped" with no delivery date, this many days after the
# dataset's last purchase, is flagged as stale (R7).
SEUIL_SHIPPED_JOURS = 60

# Silver / Gold: the analysis window used for monthly/trend KPIs (R14).
# Upper bound is exclusive: the window covers up to 2018-08-31 included.
FENETRE_DEBUT = "2017-01-01"
FENETRE_FIN = "2018-09-01"

# Gold M4: gap (hours) above which two consecutive orders from the same
# customer start a new "session".
SEUIL_SESSION_H = 24

# Gold M4: fixed horizon (days) for the repeat-purchase cohort KPI.
HORIZON_REACHAT_J = 90

# Brazilian states -> macro-region (IBGE breakdown), used by M2 and M3.
REGIONS = {
    "AC": "Norte", "AP": "Norte", "AM": "Norte", "PA": "Norte", "RO": "Norte", "RR": "Norte", "TO": "Norte",
    "AL": "Nordeste", "BA": "Nordeste", "CE": "Nordeste", "MA": "Nordeste", "PB": "Nordeste",
    "PE": "Nordeste", "PI": "Nordeste", "RN": "Nordeste", "SE": "Nordeste",
    "DF": "Centro-Oeste", "GO": "Centro-Oeste", "MT": "Centro-Oeste", "MS": "Centro-Oeste",
    "ES": "Sudeste", "MG": "Sudeste", "RJ": "Sudeste", "SP": "Sudeste",
    "PR": "Sul", "RS": "Sul", "SC": "Sul",
}


def region_col(state_col):
    """Map a Brazilian state-code column to its macro-region (NULL if unknown)."""
    region_map = F.create_map(*[x for kv in REGIONS.items() for x in (F.lit(kv[0]), F.lit(kv[1]))])
    return region_map[state_col]
