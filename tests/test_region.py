from lakehouse.constants import REGIONS, region_col


def test_all_27_states_mapped_to_5_regions():
    assert len(REGIONS) == 27
    assert set(REGIONS.values()) == {"Norte", "Nordeste", "Centro-Oeste", "Sudeste", "Sul"}


def test_region_col_maps_known_state_and_nulls_unknown(spark):
    df = spark.createDataFrame([("SP",), ("ZZ",)], ["customer_state"])
    out = df.withColumn("region", region_col(df.customer_state)).collect()
    assert out[0]["region"] == "Sudeste"
    assert out[1]["region"] is None
