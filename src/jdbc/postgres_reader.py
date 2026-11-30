
import os

from src.spark_session import get_spark_session
from dotenv import load_dotenv

load_dotenv()


JDBC_URL = "jdbc:postgresql://localhost:5432/hospital_db"


def read_postgres_table(spark, table_name):
    user = os.getenv("PG_USER")
    password = os.getenv("PG_PASSWORD")

    if not user or not password:
        raise ValueError(
            "Set HMS_PG_USER and HMS_PG_PASSWORD environment variables"
        )

    return (
        spark.read
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", table_name)
        .option("user", user)
        .option("password", password)
        .option("driver", "org.postgresql.Driver")
        .load()
    )


def main():
    spark = get_spark_session(
        app_name="HMS-PostgreSQL-JDBC-Reader",
        packages="org.postgresql:postgresql:42.7.15",
    )

    try:
        departments_df = read_postgres_table(
            spark,
            "public.departments",
        )

        print("PostgreSQL departments table:")
        departments_df.show(truncate=False)

        print("Total departments:", departments_df.count())

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
