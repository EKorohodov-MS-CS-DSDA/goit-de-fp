import mysql.connector
from configs import jdbc_config

def reset_database():
    print("Connecting to MySQL...")
    try:
        # Підключення до БД
        conn = mysql.connector.connect(
            host="217.61.57.46",
            port=3306,
            user=jdbc_config["user"],
            password=jdbc_config["password"],
            database="olympic_dataset"
        )
        cursor = conn.cursor()
        
        table_name = jdbc_config["output_table"]
        print(f"Executing SQL query: DROP TABLE IF EXISTS {table_name}")
        
        cursor.execute(f"DROP TABLE IF EXISTS {table_name}")
        conn.commit()
        
        print("Success! The old table with NULL values has been deleted.")
        
    except Exception as e:
        print(f"An error occurred: {e}")
    finally:
        if 'cursor' in locals():
            cursor.close()
        if 'conn' in locals() and conn.is_connected():
            conn.close()

if __name__ == "__main__":
    reset_database()