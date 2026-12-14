import unittest

from pyspark.sql import SparkSession

from src.medallion_pipeline import transform_gold, transform_silver


class MedallionPipelineTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("medallion-pipeline-tests")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_silver_quarantines_invalid_rows_and_gold_aggregates(self):
        bronze = self.spark.createDataFrame(
            [
                ("1001", "C001", "49.99", "2025-01-03", "web"),
                ("1001", "C001", "49.99", "2025-01-03", "web"),
                ("1002", "C002", "not-a-number", "2025-01-05", "store"),
                ("1003", "C001", "19.50", "not-a-date", "web"),
            ],
            ["order_id", "customer_id", "amount", "order_date", "channel"],
        )

        silver, rejects = transform_silver(bronze)
        gold_rows = transform_gold(silver).collect()

        self.assertEqual(silver.count(), 1)
        self.assertEqual(rejects.count(), 2)
        self.assertEqual(len(gold_rows), 1)
        self.assertEqual(gold_rows[0]["customer_id"], "C001")
        self.assertEqual(gold_rows[0]["order_month"], "2025-01")
        self.assertEqual(gold_rows[0]["order_count"], 1)
        self.assertEqual(str(gold_rows[0]["total_revenue"]), "49.99")


if __name__ == "__main__":
    unittest.main()
