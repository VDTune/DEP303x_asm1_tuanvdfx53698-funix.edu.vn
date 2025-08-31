from pyspark.sql import *
from pyspark.sql.functions import spark_partition_id

if __name__ == "__main__":
    spark = SparkSession.builder.master("local").appName("abc").getOrCreate()
    
    csvDF = spark.read.format('parquet').load("data/flight-time.parquet")
    
    validColumns = [c for c in csvDF.columns if c and not c.startswith("Unnamed")]
    
    cleanedDF = csvDF.select(validColumns)
    
    spark.sql('CREATE DATABASE IF NOT EXISTS DBDB')
    spark.catalog.setCurrentDatabase('DBDB')
    
    cleanedDF.write.format('parquet').mode('overwrite').bucketBy(8, 'FL_DATE').sortBy('FL_DATE').saveAsTable('db')
    
    sql = spark.sql('SELECT * FROM db LIMIT 2')
    sql.show()