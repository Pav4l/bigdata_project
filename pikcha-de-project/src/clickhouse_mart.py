import clickhouse_connect
from src.config import CH_HOST, CH_PORT, CH_USER, CH_PASSWORD, CH_DB


MART_SQL = """
INSERT INTO pikcha.mart_events
SELECT
    event_id,
    user_id,
    session_id,
    request_id,
    event_time,
    event_type,
    trim(prompt_text)                                   AS prompt_text,
    length(trim(prompt_text))                           AS prompt_length,
    coalesce(negative_prompt, '')                       AS negative_prompt,
    lower(trim(style))                                  AS style,
    model_version,
    aspect_ratio,
    width,
    height,
    steps,
    cfg_scale,
    seed,
    lower(trim(status))                                 AS status,
    coalesce(error_code, '')                            AS error_code,
    generation_time_sec,
    queue_time_sec,
    tokens_spent,
    lower(trim(plan_type))                              AS plan_type,
    upper(coalesce(country, 'UNKNOWN'))                 AS country,
    lower(trim(device_type))                            AS device_type,
    app_version,
    is_mobile,
    coalesce(referrer, '')                              AS referrer,
    image_size_bytes,
    payment_id
FROM pikcha.raw_events
"""


def run() -> None:
    ch = clickhouse_connect.get_client(
        host=CH_HOST, port=CH_PORT,
        username=CH_USER, password=CH_PASSWORD,
        database=CH_DB,
    )

    ch.command("TRUNCATE TABLE pikcha.mart_events")
    ch.command(MART_SQL)

    result = ch.query("SELECT count() FROM pikcha.mart_events")
    count = result.result_rows[0][0]
    print(f"[clickhouse_mart] mart_events содержит {count} строк")


if __name__ == "__main__":
    run()