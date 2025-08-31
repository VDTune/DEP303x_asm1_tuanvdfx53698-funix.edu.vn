from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, regexp_replace, regexp_extract, explode, split, lower, count, sum as sum_, lit,  when, to_timestamp
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, TimestampType
from pyspark.sql.window import Window
import logging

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
        
    # Yêu cầu 1: Tính số lần xuất hiện của các ngôn ngữ lập trình
    
    logger.info("Counting programming languages")
    # Danh sách NNLT
    languages = ["Java", "Python", "C\\+\\+", "C#", "Go", "Ruby", "Javascript", "PHP", "HTML", "CSS", "SQL"]
    pattern = r"(?i)\b(" + "|".join(languages) + r")\b"
    # Loại bỏ thẻ HTML trong Body
    questions_df = questions_df.withColumn("Body", regexp_replace(col("Body"), "<[^>]+>", ""))
    
    # Lọc ngôn ngữ lập trình từ Body và đếm 
    lang_df = questions_df.filter(col("Body").isNotNull()) \
        .select(regexp_extract(col("Body"), pattern, 1).alias("Languages")) \
        .filter(col("Languages") != "") \
        .groupBy("Languages").agg(count("*").alias("Count")) \
        .orderBy("Count", ascending=False)
    lang_df.show()
    
    # Yêu cầu 2 : Tìm các domain được sử dụng nhiều nhất trong các câu hỏi
    logger.info("Finding top 20 domains")
    domain_pattern = r'https?://([a-zA-Z0-9.-]+\.[a-zA-Z]{2,})(?:/[^<\s]*)?'
    url_df = questions_df.filter(col("Body").isNotNull())\
        .withColumn("Body", regexp_replace(col("Body"), "<[^>]+>", ""))\
        .select(explode(split(col("Body"), "\\s+")).alias("URL")) \
        .withColumn("Domain", regexp_extract(col("URL"), domain_pattern, 1))\
        .filter(col("Domain") != "")\
        .withColumn("Domain", lower(col("Domain"))) \
        .groupBy("Domain").agg(count("*").alias("Count"))\
        .orderBy(col("Count").desc())\
        .limit(20)
    url_df.show()
    
    # Yêu cầu 3 : Tính tổng điểm của User theo từng ngày
    logger.info("Counting Score per Day")
    score_df = answers_df.filter(col("OwnerUserId").isNotNull())\
        .select("OwnerUserId", "CreationDate", "Score")
    score_window = Window.partitionBy("OwnerUserId", "CreationDate")
    score_df = score_df.withColumn("TotalScore", sum_("Score").over(score_window))
    
    score_df.select("OwnerUserId", "CreationDate", "TotalScore").orderBy("TotalScore", ascending=False).show()
    
    # Yêu cầu 4: Tính tổng số điểm mà User đạt được trong một khoảng thời gian
    logger.info("Calculating total score per user in the specified time range")
    
    filtered_df = answers_df.filter(
    (col("CreationDate") >= to_date(lit(START), "dd-MM-yyyy")) &
    (col("CreationDate") <= to_date(lit(END), "dd-MM-yyyy")) &
    (col("OwnerUserId").isNotNull()))
    
    filtered_score_df = filtered_df.groupBy("OwnerUserId")\
        .agg(sum_("Score").alias("TotalScore"))\
        .orderBy("OwnerUserId")
    filtered_score_df.show()
    
    # Yêu cầu 5: Tìm các câu hỏi có nhiều câu trả lời
    logger.info("Finding good question")
    join_expr = questions_df.Id == answers_df.ParentId
    q_and_a_df = questions_df.join(answers_df, join_expr, "left")
    
    answers_count_df = q_and_a_df.groupBy(questions_df.Id).agg(count(answers_df.Id).alias("AnswerCount"))
    good_question_df = answers_count_df.filter(col("AnswerCount") > 5).orderBy("Id")
    
    good_question_df.show(20)