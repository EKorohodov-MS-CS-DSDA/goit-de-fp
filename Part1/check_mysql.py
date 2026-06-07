from pyspark.sql import SparkSession
from configs import jdbc_config, spark_config

def check_mysql():
    # Start Spark session with MySQL connector
    spark = SparkSession.builder \
        .appName("CheckMySQL") \
        .config("spark.jars", spark_config["mysql_connector_jar"]) \
        .getOrCreate()
        
    spark.sparkContext.setLogLevel("WARN")

    print(f"Connecting to MySQL and reading table {jdbc_config['output_table']}...")
    
    # Read the results
    df = spark.read.format("jdbc").options(
        url=jdbc_config["url"],
        driver="com.mysql.cj.jdbc.Driver",
        dbtable=jdbc_config["output_table"],
        user=jdbc_config["user"],
        password=jdbc_config["password"]
    ).load()

    # Print the first 20 rows in table format
    print("\n" + "="*80)
    print("RESULTS IN MYSQL DATABASE:")
    print("="*80)
    df.show(20, truncate=False)

if __name__ == "__main__":
    check_mysql()