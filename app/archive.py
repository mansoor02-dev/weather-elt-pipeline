import boto3
import pandas as pd
from sqlalchemy import create_engine, text
from config import DB_CONFIG
from datetime import datetime, timezone

DATABASE_URL = f"postgresql+psycopg2://{DB_CONFIG['user']}:{DB_CONFIG['password']}@{DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['dbname']}?sslmode=require"
engine = create_engine(DATABASE_URL)

def archive_to_s3():
    # pull yesterday's data
    with engine.connect() as conn:
        df = pd.read_sql(text("""
            SELECT * FROM weather_readings
            WHERE ingested_at::date = CURRENT_DATE - INTERVAL '1 day'
        """), conn)

    if df.empty:
        print("No data to archive")
        return

    # save as CSV locally then upload
    date_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    filename = f"/tmp/weather_{date_str}.csv"
    df.to_csv(filename, index=False)

    s3 = boto3.client(
        "s3",
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
        region_name="eu-north-1"
    )

    bucket = "weather-elt-archive-mansoor" # bucket name
    s3.upload_file(filename, bucket, f"daily/{date_str}.csv")
    print(f"Archived {len(df)} rows to s3://{bucket}/daily/{date_str}.csv")

if __name__ == "__main__":
    import os
    from dotenv import load_dotenv
    load_dotenv()
    archive_to_s3()