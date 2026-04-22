from utils.spark_session import get_spark_session
from extraction.reader import DBReader
import sys

def main():
    spark = get_spark_session("OCP-Sandbox-POC")
    try:
        reader = DBReader(spark)
        df = reader.read_db()
        print("--- IAM Extraction Successful ---")
        df.show(truncate=False)
    except Exception as e:
        print(f"POC Job Failed: {e}")
        sys.exit(1)
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
