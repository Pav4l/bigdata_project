import uuid
import random
from datetime import datetime, timedelta
from pymongo import MongoClient
from src.config import (
    MONGO_URI, MONGO_DB,
    GENERATE_USERS, GENERATE_EVENTS_PER_USER, GENERATE_DAYS,
)
from src.schema import FIELDS

# ============ ШАБЛОНЫ ДЛЯ ПРОМПТОВ ============

PROMPT_SUBJECTS = [
    "a majestic lion with a golden mane",
    "a serene mountain landscape",
    "a curious orange cat",
    "a cyberpunk cityscape with neon lights",
    "a portrait of an elderly fisherman",
    "a mystical forest with glowing mushrooms",
    "a futuristic spaceship",
    "a blooming cherry blossom tree",
    "a wise old owl perched on a branch",
    "a vintage red car on a cobblestone street",
    "a calm ocean under a full moon",
    "a fire-breathing dragon in a mountain cave",
    "a young woman with flowing hair in a garden",
    "a lighthouse on a rocky cliff during a storm",
    "a cute panda eating bamboo in a forest",
    "a samurai standing in a misty bamboo grove",
    "an astronaut floating in a colorful nebula",
    "a cozy cafe on a rainy afternoon",
    "a colorful hot air balloon over a valley",
    "a majestic eagle soaring above the mountains",
    "a ballerina performing on a grand stage",
    "a steaming cup of coffee on a wooden table",
    "a sunflower field under a bright blue sky",
    "a fairy-tale castle surrounded by clouds",
    "a wolf howling at the moon in a snowy forest",
]

PROMPT_SETTINGS = [
    "at golden hour with warm dramatic lighting",
    "in a misty forest, moody atmosphere",
    "on a stormy sea, cinematic composition",
    "in a peaceful meadow, soft natural light",
    "in a snowy village at night with glowing windows",
    "on a distant alien planet with purple sky",
    "in an ancient temple, dust particles in light beams",
    "at a bustling market, vibrant colors",
    "by a quiet lake reflecting the sky",
    "in a library filled with old books, warm light",
    "in a rainy neon-lit alley, reflections on wet pavement",
    "in a sunlit forest clearing, morning dew",
    "on a mountain peak above the clouds",
    "in a fantasy landscape with floating islands",
    "in a cozy interior with soft candlelight",
    "on a snow-covered mountain at dawn",
]

PROMPT_STYLE_TAGS = [
    "photorealistic, ultra detailed, 8K resolution",
    "oil painting, soft brushstrokes, rich colors, museum quality",
    "anime style, vibrant colors, dynamic composition, Studio Ghibli",
    "watercolor, delicate details, pastel palette, gentle washes",
    "cyberpunk aesthetic, neon lights, cinematic lighting, Blade Runner",
    "fantasy art, epic composition, dramatic lighting, concept art",
    "minimalist, clean composition, modern design, negative space",
    "vintage photography, film grain, sepia tones, 1960s aesthetic",
    "3D render, volumetric lighting, high detail, Unreal Engine",
    "impressionist, visible brushstrokes, warm palette, Monet-inspired",
    "digital painting, concept art, matte painting, highly detailed",
    "cinematic still, film-like grain, anamorphic lens, dramatic",
]

NEGATIVE_PROMPTS = [
    "blurry, low quality, deformed, extra limbs, watermark",
    "text, logo, signature, low resolution, jpeg artifacts",
    "distorted, ugly, misshapen, bad anatomy, bad proportions",
    "nsfw, nude, explicit content, copyrighted material",
    "cartoonish, oversaturated, low detail, badly drawn hands",
    "",
    "",
]

# ============ КАТЕГОРИАЛЬНЫЕ ЗНАЧЕНИЯ ПОЛЕЙ ============

STYLE_VALUES = ["realism", "anime", "cyberpunk", "oil_painting", "3d_render", "watercolor"]
PLANS = ["free", "pro", "enterprise"]
STATUSES = ["done", "done", "done", "done", "failed"]
COUNTRIES = ["RU", "KZ", "BY", "US", "DE", "FR"]
DEVICES = ["desktop", "mobile", "tablet"]
ASPECT_RATIOS = ["1:1", "16:9", "9:16", "4:3"]
MODELS = ["sdxl-1.0", "sdxl-1.5", "midjourney-v6", "dalle-3"]
APP_VERSIONS = ["1.0.0", "1.1.0", "1.2.0", "2.0.0"]
REFERRERS = ["", "google", "vk", "telegram", "direct"]
ERROR_CODES = ["TIMEOUT", "OOM", "NSFW", "ERR_500"]


def generate_prompt() -> str:
    return f"{random.choice(PROMPT_SUBJECTS)}, {random.choice(PROMPT_SETTINGS)}, {random.choice(PROMPT_STYLE_TAGS)}"


def generate_negative_prompt() -> str:
    return random.choice(NEGATIVE_PROMPTS)


def generate_event(user_id: int) -> dict:
    now = datetime.utcnow()
    event_time = now - timedelta(
        days=random.randint(0, GENERATE_DAYS),
        hours=random.randint(0, 23),
        minutes=random.randint(0, 59),
    )
    status = random.choice(STATUSES)
    event_type = "request_completed" if status == "done" else "request_failed"
    prompt_text = generate_prompt()
    width = random.choice([512, 768, 1024, 2048])
    height = random.choice([512, 768, 1024, 2048])
    has_payment = random.random() < 0.15

    return {
        "event_id": str(uuid.uuid4()),
        "user_id": user_id,
        "session_id": str(uuid.uuid4()),
        "request_id": str(uuid.uuid4()),
        "event_time": event_time.isoformat(),
        "event_type": event_type,
        "prompt_text": prompt_text,
        "prompt_length": len(prompt_text),
        "negative_prompt": generate_negative_prompt(),
        "style": random.choice(STYLE_VALUES),
        "model_version": random.choice(MODELS),
        "aspect_ratio": random.choice(ASPECT_RATIOS),
        "width": width,
        "height": height,
        "steps": random.choice([20, 30, 50, 100]),
        "cfg_scale": round(random.uniform(1.0, 20.0), 2),
        "seed": random.randint(0, 2**32),
        "status": status,
        "error_code": "" if status == "done" else random.choice(ERROR_CODES),
        "generation_time_sec": round(random.uniform(2.0, 60.0), 2) if status == "done" else None,
        "queue_time_sec": round(random.uniform(0.1, 30.0), 2),
        "tokens_spent": random.randint(1, 50),
        "plan_type": random.choice(PLANS),
        "country": random.choice(COUNTRIES),
        "device_type": random.choice(DEVICES),
        "app_version": random.choice(APP_VERSIONS),
        "is_mobile": random.random() < 0.6,
        "referrer": random.choice(REFERRERS),
        "image_size_bytes": random.randint(50_000, 5_000_000) if status == "done" else None,
        "payment_id": str(uuid.uuid4()) if has_payment else None,
    }


def run() -> None:
    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB]
    col = db["events_raw"]
    col.drop()

    events = []
    for user_id in range(1, GENERATE_USERS + 1):
        for _ in range(random.randint(1, GENERATE_EVENTS_PER_USER)):
            events.append(generate_event(user_id))

    col.insert_many(events)

    sample = events[0]
    missing = [f for f in FIELDS if f not in sample]
    assert not missing, f"В событии отсутствуют поля: {missing}"

    print(f"[generator] Записано {len(events)} событий в MongoDB {MONGO_DB}.events_raw")
    print(f"[generator] Все 30 полей присутствуют")
    print(f"[generator] Пример prompt: {sample['prompt_text']}")
    print(f"[generator] prompt_length={sample['prompt_length']} == len(prompt)={len(sample['prompt_text'])}")


if __name__ == "__main__":
    run()