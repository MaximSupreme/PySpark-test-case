import pytest
from pyspark.sql import SparkSession

from product_category import get_product_category_pairs


class TestProductCategoryPairs:

    @pytest.fixture(scope="class")
    def spark(self):
        spark = SparkSession.builder \
            .appName("ProductCategoryTest") \
            .master("local[2]") \
            .getOrCreate()
        yield spark
        spark.stop()

    @pytest.fixture
    def sample_data(self, spark):
        products_data = [
            (1, "Laptop"),
            (2, "Mouse"), 
            (3, "Keyboard"),
            (4, "Monitor"),
            (5, "Headphones")
        ]
        categories_data = [
            (1, "Electronics"),
            (2, "Peripherals"),
            (3, "Audio")
        ]
        relations_data = [
            (1, 1),
            (2, 2),
            (3, 2),
            (5, 3),
            (1, 2),
        ]
        products_df = spark.createDataFrame(products_data, ["product_id", "product_name"])
        categories_df = spark.createDataFrame(categories_data, ["category_id", "category_name"])
        relations_df = spark.createDataFrame(relations_data, ["product_id", "category_id"])
        return products_df, categories_df, relations_df

    def test_basic_functionality(self, spark, sample_data):
        products_df, categories_df, relations_df = sample_data
        result_df = get_product_category_pairs(products_df, categories_df, relations_df)
        result = result_df.collect()
        assert result_df.count() == 6
        expected_pairs = [
            ("Laptop", "Electronics"),
            ("Laptop", "Peripherals"), 
            ("Mouse", "Peripherals"),
            ("Keyboard", "Peripherals"),
            ("Headphones", "Audio"),
            ("Monitor", None)
        ]
        result_pairs = [(row.product_name, row.category_name) for row in result]
        assert sorted(result_pairs) == sorted(expected_pairs)

    def test_products_without_categories(self, spark, sample_data):
        products_df, categories_df, relations_df = sample_data
        result_df = get_product_category_pairs(products_df, categories_df, relations_df)
        products_without_categories = result_df.filter(col("category_name").isNull())
        products_without_categories_list = [row.product_name for row in products_without_categories.collect()]
        assert "Monitor" in products_without_categories_list
        assert len(products_without_categories_list) == 1

    def test_empty_relations(self, spark):
        products_data = [(1, "Product1"), (2, "Product2")]
        categories_data = [(1, "Category1")]
        relations_data = []
        products_df = spark.createDataFrame(products_data, ["product_id", "product_name"])
        categories_df = spark.createDataFrame(categories_data, ["category_id", "category_name"]) 
        relations_df = spark.createDataFrame(relations_data, ["product_id", "category_id"])
        result_df = get_product_category_pairs(products_df, categories_df, relations_df)
        result = result_df.collect()
        assert result_df.count() == 2
        assert all(row.category_name is None for row in result)

    def test_empty_categories(self, spark):
        products_data = [(1, "Product1")]
        categories_data = []
        relations_data = [(1, 1)]
        products_df = spark.createDataFrame(products_data, ["product_id", "product_name"])
        categories_df = spark.createDataFrame(categories_data, ["category_id", "category_name"])
        relations_df = spark.createDataFrame(relations_data, ["product_id", "category_id"])
        result_df = get_product_category_pairs(products_df, categories_df, relations_df)
        assert result_df.count() == 1
        assert result_df.first().product_name == "Product1"
        assert result_df.first().category_name is None


if __name__ == "__main__":
    spark = SparkSession.builder.appName("ProductCategoryApp").getOrCreate()
    products_df = spark.createDataFrame([
        (1, "Laptop"), (2, "Mouse"), (3, "Keyboard"), 
        (4, "Monitor"), (5, "Headphones")
    ], ["product_id", "product_name"])
    categories_df = spark.createDataFrame([
        (1, "Electronics"), (2, "Peripherals"), (3, "Audio")
    ], ["category_id", "category_name"])
    relations_df = spark.createDataFrame([
        (1, 1), (2, 2), (3, 2), (5, 3), (1, 2)
    ], ["product_id", "category_id"])
    result = get_product_category_pairs(products_df, categories_df, relations_df)
    print("Результат:")
    result.show()
    spark.stop()
