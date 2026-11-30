from lakehouse.stats import normal_mean_margin, wilson_count_ci, wilson_rate_ci


def test_wilson_count_ci_matches_closed_form(spark):
    k, n, z = 3, 10, 1.96
    p = k / n
    d = 1 + z ** 2 / n
    centre = (p + z ** 2 / (2 * n)) / d
    marge = z * ((p * (1 - p) / n + z ** 2 / (4 * n * n)) ** 0.5) / d
    expected_bas, expected_haut = round(centre - marge, 4), round(centre + marge, 4)

    df = spark.createDataFrame([(k, n)], ["k", "n"])
    out = wilson_count_ci(df, "k", "n").collect()[0]

    assert out["taux"] == round(p, 4)
    assert abs(out["ic95_bas"] - expected_bas) < 1e-9
    assert abs(out["ic95_haut"] - expected_haut) < 1e-9


def test_wilson_rate_ci_matches_closed_form(spark):
    import math
    p, n, z = 0.2, 50, 1.96
    d = 1 + z ** 2 / n
    centre = (p + z ** 2 / (2 * n)) / d
    marge = z * math.sqrt(p * (1 - p) / n + z ** 2 / (4 * n * n)) / d
    expected_bas, expected_haut = round(centre - marge, 4), round(centre + marge, 4)

    df = spark.createDataFrame([(p, n)], ["taux_retard", "n_commandes"])
    out = wilson_rate_ci(df, "taux_retard", "n_commandes").collect()[0]

    assert abs(out["ic95_bas"] - expected_bas) < 1e-9
    assert abs(out["ic95_haut"] - expected_haut) < 1e-9
    assert out["ic95_bas"] < p < out["ic95_haut"]


def test_normal_mean_margin(spark):
    df = spark.createDataFrame([(1.0, 4)], ["ecart_type", "n_avis"])
    out = normal_mean_margin(df, "ecart_type", "n_avis").collect()[0]
    # z=1.96, std=1.0, n=4 -> marge = 1.96 * 1.0 / sqrt(4) = 0.98
    assert out["marge95"] == 0.98
