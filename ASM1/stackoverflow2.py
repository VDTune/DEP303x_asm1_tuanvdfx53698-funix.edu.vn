from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, regexp_replace, regexp_extract, explode, split, lower, count, sum as sum_, lit,  when, to_timestamp
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, TimestampType
from pyspark.sql.window import Window
import logging
from pyspark.sql import functions as F

START = '01-01-2013'
END = '01-01-2014'

if __name__ == "__main__":
    # Thiết lập logging Python
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(name)s: %(message)s')
    logger = logging.getLogger(__name__)

    spark = SparkSession \
        .builder \
        .master('local[*]') \
        .appName('MyApp') \
        .config("spark.mongodb.read.connection.uri", "mongodb://localhost:27017/DEP303x_ASM1")\
        .config("spark.executor.memory", "8g") \
        .config("spark.driver.memory", "4g") \
        .config("spark.executor.cores", "2") \
        .getOrCreate()

    logger.info("SparkSession created successfully")

    # Schema cho Questions
    questions_schema = StructType([
        StructField("Id", IntegerType(), True),
        StructField("OwnerUserId", IntegerType(), True),
        StructField("CreationDate", StringType(), True),
        StructField("ClosedDate", StringType(), True),
        StructField("Score", IntegerType(), True),
        StructField("Title", StringType(), True),
        StructField("Body", StringType(), True)
    ])
    
    # Schema cho Answers
    answers_schema = StructType([
        StructField("Id", IntegerType(), True),
        StructField("OwnerUserId", StringType(), True),
        StructField("CreationDate", StringType(), True),
        StructField("ParentId", IntegerType(), True),
        StructField("Score", IntegerType(), True),
        StructField("Body", StringType(), True)
        
    ])

    #Đọc dữ liệu từ mongo
    logger.info("Attempting to load data from MongoDB")
    try:
        questions_df = spark.read \
            .format("mongodb") \
            .option("collection", "Questions")\
            .schema(questions_schema) \
            .load()
        logger.info("Questions Data loaded successfully")

        if questions_df.count() == 0:
            logger.error("NO DATA")
            spark.stop()
            exit(1)
        questions_df.printSchema()
        
        answers_df = spark.read \
            .format("mongodb")\
            .option("collection", "Answers")\
            .schema(answers_schema)\
            .load()
        logger.info("Questions Data loaded successfully")
        if answers_df.count() == 0:
            logger.error("NO DATA")
            spark.stop()
            exit(1)
        answers_df.printSchema()

    except Exception as e:
        import traceback
        logger.error(f"Failed to load data from MongoDB: {str(e)}\n{traceback.format_exc()}")
        spark.stop()
        exit(1)

    # Chuẩn hóa dữ liệu
    questions_df = questions_df.withColumn("OwnerUserId", when(col("OwnerUserId") == "NA", None).otherwise(col("OwnerUserId").cast("int"))) \
        .withColumn("CreationDate", to_date(col("CreationDate"), "yyyy-MM-dd'T'HH:mm:ss'Z'")) \
        .withColumn("ClosedDate", when(col("ClosedDate") == "NA", None).otherwise(to_date(col("ClosedDate"), "yyyy-MM-dd'T'HH:mm:ss'Z'")))
    
    answers_df = answers_df.withColumn("OwnerUserId",when(col("OwnerUserId").rlike("^[0-9]+$"), col("OwnerUserId").cast("int"))
    .otherwise(None)) \
        .withColumn("CreationDate", to_date(col("CreationDate"), "yyyy-MM-dd'T'HH:mm:ss'Z'")) \
        .withColumn("Score", col("Score").cast(IntegerType()))
    
    answer_count = questions_df.alias("q") \
    .join(
        answers_df.alias("a"),
        col("q.Id") == col("a.ParentId"),
        "left"   # left join để giữ lại cả câu hỏi không có trả lời
    ) \
    .groupBy("q.Id") \
    .agg(F.count("a.Id").alias("Number of answers")) \
    .orderBy("q.Id")

    # Hiển thị kết quả
    answer_count.show(20, truncate=False)

    # Xuất ra file CSV (nếu muốn lưu kết quả)
    answer_count.coalesce(1) \
        .write.mode("overwrite") \
        .option("header", "true") \
        .csv("output/answer_count.csv")
