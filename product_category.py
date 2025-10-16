from pyspark.sql import DataFrame


def get_product_category_pairs(
        products_df: DataFrame,
        categories_df: DataFrame,
        relations_df: DataFrame
    ) -> DataFrame:
    result_df = (
        products_df
        .join(relations_df, "product_id", "left")
        .join(categories_df, "category_id", "left")
        .select("product_name", "category_name")
        .fillna({"category_name": "No Category"})
    )

    return result_df
