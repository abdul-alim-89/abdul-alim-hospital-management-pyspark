
from pyspark.sql import DataFrame, SparkSession


def register_hms_views(
    appointments_df: DataFrame,
    doctor_df: DataFrame
) -> None:

    appointments_df.createOrReplaceTempView("appointments")
    doctor_df.createOrReplaceTempView("doctors")


def get_doctor_performance_sql(
    spark: SparkSession
) -> DataFrame:

    query = """
        SELECT
            a.doctor_id,
            CONCAT_WS(
                ' ',
                d.first_name,
                d.last_name
            ) AS doctor_name,
            d.department_id,
            COUNT(*) AS total_appointments,
            SUM(a.fees) AS total_revenue,
            AVG(a.fees) AS average_fees,
            MIN(a.fees) AS minimum_fees,
            MAX(a.fees) AS maximum_fees

        FROM appointments a

        INNER JOIN doctors d
            ON a.doctor_id = d.doctor_id

        WHERE a.status = 'CONFIRMED'
          AND a.fees > 0

        GROUP BY
            a.doctor_id,
            d.first_name,
            d.last_name,
            d.department_id

        ORDER BY
            total_revenue DESC,
            doctor_name ASC,
            doctor_id ASC
    """

    return spark.sql(query)


def get_department_performance_sql(
    spark: SparkSession
) -> DataFrame:

    query = """
        SELECT
            d.department_id,
            COUNT(*) AS total_appointments,
            SUM(a.fees) AS total_revenue,
            AVG(a.fees) AS average_fees

        FROM appointments a

        INNER JOIN doctors d
            ON a.doctor_id = d.doctor_id

        WHERE a.status = 'CONFIRMED'
          AND a.fees > 0

        GROUP BY d.department_id

        ORDER BY total_revenue DESC
    """

    return spark.sql(query)
