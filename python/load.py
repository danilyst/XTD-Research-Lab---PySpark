from pyspark.sql import SparkSession
import os
import sys
from dotenv import load_dotenv
from config import DB_CONFIG

load_dotenv()  # Load environment variables from .env file

# Configure Spark Environment Variables
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

# Spark Session Configuration
spark = SparkSession.builder.appName("XTD_Research_Lab").master("local[*]").config("spark.driver.memory", "4g").getOrCreate()

# Ignore unnecessary Spark warnings
spark.sparkContext.setLogLevel("ERROR")

# JDBC url for PostgreSQL connection
jdbc_url = (
    f"jdbc:postgresql://{DB_CONFIG['host']}:"
    f"{DB_CONFIG['port']}/"
    f"{DB_CONFIG['name']}"
)

try:

  # Read Gold Layer Data  
    gold_df = spark.read.option("header", True).csv("./data/gold_carbon_historical.csv/part-00000-99948607-eb7b-4992-9d2f-d7a6da351e49-c000.csv")

    record_count = gold_df.count()
    print(f"Total Records to Load: {record_count}")

# Load  
    gold_df.write \
        .format("jdbc") \
        .option("url", jdbc_url) \
        .option("dbtable", "gold_carbon_intensity") \
        .option("user", DB_CONFIG['user']) \
        .option("password", DB_CONFIG['password']) \
        .option("driver", "org.postgresql.Driver") \
        .mode("overwrite") \
        .save()

    print("Gold Layer Successfully Loaded into PostgreSQL")

except Exception as e:
    print(f"Load Process Failed: {e}")

finally:

    spark.stop()