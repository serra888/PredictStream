import os
import psycopg2
from psycopg2.extras import execute_values


def save_predictions(rows):

    if not rows:
        return

    connection = psycopg2.connect(
        host="localhost",
        port=5432,
        dbname="predictstream",
        user="spark",
        password=os.environ["POSTGRES_PASSWORD"]
    )

    try:
        with connection:
            with connection.cursor() as cursor:

                query = """
                    INSERT INTO predictions (
                        udi,
                        product_id,
                        type,
                        air_temperature,
                        process_temperature,
                        rotational_speed,
                        torque,
                        tool_wear,
                        temperature_difference,
                        mechanical_power,
                        wear_torque_interaction,
                        risk_score,
                        risk_level,
                        prediction,
                        actual_failure,
                        event_time,
                        processed_at,
                        latency_seconds,
                        kafka_partition,
                        kafka_offset,
                        batch_id
                    )
                    VALUES %s
                    ON CONFLICT (
                        kafka_partition,
                        kafka_offset
                    )
                    DO NOTHING
                """

                execute_values(
                    cursor,
                    query,
                    rows
                )

        print(f"Database write completed: {len(rows)} rows")

    finally:
        connection.close()
