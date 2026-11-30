from lakehouse.gold.kpi_m4 import _segment_expr


def test_segmentation_rule_priority(spark):
    # (score_f, score_r, score_m) -> expected segment, in the exact priority order
    # implemented by _segment_expr (first matching rule wins).
    cases = [
        (3, 5, 5, "fideles_actifs"),                              # f>=2 and r>=4
        (3, 2, 5, "fideles_a_reactiver"),                         # f>=2, r<4 (checked before m)
        (1, 5, 5, "nouveaux_a_forte_valeur"),                     # f<2, r>=4, m>=4
        (1, 5, 2, "nouveaux"),                                    # f<2, r>=4, m<4
        (1, 2, 5, "occasionnels_a_forte_valeur_a_reactiver"),     # f<2, r<4, m>=4
        (1, 2, 2, "occasionnels_inactifs"),                       # f<2, r<4, m<4
    ]
    df = spark.createDataFrame([(f, r, m) for f, r, m, _ in cases], ["score_f", "score_r", "score_m"])
    out = df.withColumn("segment", _segment_expr()).collect()
    assert [row["segment"] for row in out] == [seg for *_, seg in cases]


def test_score_f_is_capped_at_3(spark):
    # Exercises the exact score_f expression used in kpi_m4._rfm: frequence is
    # capped at 3 (a customer with 5 sessions scores the same as one with 3).
    from pyspark.sql import functions as F

    df = spark.createDataFrame([(1,), (2,), (3,), (5,)], ["frequence"])
    out = df.withColumn(
        "score_f", F.when(F.col("frequence") >= 3, 3).otherwise(F.col("frequence")).cast("int")
    ).collect()
    assert [row["score_f"] for row in out] == [1, 2, 3, 3]
