"""
Схема события. 30 полей — это исходный датасет.
PySpark-джоба обрабатывает минимум 10 из них (см. spark_etl.py).
"""

FIELDS = [
    "event_id",
    "user_id",
    "session_id",
    "request_id",
    "event_time",
    "event_type",
    "prompt_text",
    "prompt_length",
    "negative_prompt",
    "style",
    "model_version",
    "aspect_ratio",
    "width",
    "height",
    "steps",
    "cfg_scale",
    "seed",
    "status",
    "error_code",
    "generation_time_sec",
    "queue_time_sec",
    "tokens_spent",
    "plan_type",
    "country",
    "device_type",
    "app_version",
    "is_mobile",
    "referrer",
    "image_size_bytes",
    "payment_id",
]

assert len(FIELDS) == 30, f"Ожидалось 30 полей, получилось {len(FIELDS)}"