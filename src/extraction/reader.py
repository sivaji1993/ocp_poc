import os
import pyodbc
from pyspark.sql import SparkSession

class DBReader:
    def __init__(self, spark: SparkSession):
        self.spark = spark

    def read_db(self):
        # All parameters retrieved from secure OCP Secrets
        server = os.getenv('DB_SERVER')
        database = os.getenv('DB_NAME')
        user = os.getenv('DB_USER')
        pwd = os.getenv('DB_PASS')
        driver = os.getenv('DB_DRIVER')

        conn_str = f'DRIVER={{{driver}}};SERVER={server};DATABASE={database};UID={user};PWD={pwd}'
        
        try:
            print(f"Establishing secure connection to: {server}")
            conn = pyodbc.connect(conn_str)
            cursor = conn.cursor()
            
            # Executing the tested IAM query
            identity_id = 'a1234567'
            query = "SELECT * FROM [IAM IADW].[Dim Identity] WHERE Identity_ID = ?"
            cursor.execute(query, (identity_id,))
            res = cursor.fetchall()   
            
            if not res:
                print("No records found.")
                return self.spark.createDataFrame([], [])

            columns = [column[0] for column in cursor.description]
            data = [tuple(row) for row in res]
            
            cursor.close()
            conn.close()
            return self.spark.createDataFrame(data, columns)
        except Exception as ex:
            print(f"Database Error: {ex}")
            raise
