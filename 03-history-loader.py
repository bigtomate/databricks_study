# Databricks notebook source
# MAGIC %run ./01_config

# COMMAND ----------

class HistoryLoader():
    def __init__(self, env):
        Conf = Config()
        self.landing_zone = Conf.base_dir_data + "/raw"      
        self.test_data_dir = Conf.base_dir_data + "/test_data"
        self.catalog = env
        self.db_name = Conf.db_name
        
    def load_date_lookup(self):        
        from pyspark.sql import functions as F
        print(f"Loading date_lookup table...", end='')
        source = f"{self.test_data_dir}/6-date-lookup.json"
        df = (spark.read.json(source)
                   .select(F.col("date").cast("date"), F.col("week").cast("int"), F.col("year").cast("int"),
                           F.col("month").cast("int"), F.col("dayofweek").cast("int"), F.col("dayofmonth").cast("int"),
                           F.col("dayofyear").cast("int"), F.col("week_part").cast("string")))
        count = df.count()
        if count == 0:
            raise ValueError(f"No rows read from {source}")
        df.write.mode("overwrite").saveAsTable(f"{self.catalog}.{self.db_name}.date_lookup")
        print(f"Done ({count} rows)")
        
    def load_history(self):
        import time
        start = int(time.time())
        print(f"\nStarting historical data load ...")
        self.load_date_lookup()
        print(f"Historical data load completed in {int(time.time()) - start} seconds")
        
    def assert_count(self, table_name, expected_count):
        print(f"Validating record counts in {table_name}...", end='')
        actual_count = spark.read.table(f"{self.catalog}.{self.db_name}.{table_name}").count()
        assert actual_count == expected_count, f"Expected {expected_count:,} records, found {actual_count:,} in {table_name}" 
        print(f"Found {actual_count:,} / Expected {expected_count:,} records: Success")        
        
    def validate(self):
        import time
        start = int(time.time())
        print(f"\nStarting historical data load validation...")
        self.assert_count(f"date_lookup", 365)
        print(f"Historical data load validation completed in {int(time.time()) - start} seconds")               
