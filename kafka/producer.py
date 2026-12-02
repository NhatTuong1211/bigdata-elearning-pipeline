import random
import time
import json
from datetime import datetime
from kafka import KafkaProducer

KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
TOPIC_NAME              = 'elearning-events'
INTERVAL_SECONDS        = 1.0

student_ids = list(range(1001, 1101))

course_catalog = [
    {"course_id": "AI101", "course_name": "Introduction to Artificial Intelligence"},
    {"course_id": "BD201", "course_name": "Big Data Analytics"},
    {"course_id": "ML301", "course_name": "Machine Learning"},
    {"course_id": "WD101", "course_name": "Web Development"},
    {"course_id": "DS202", "course_name": "Data Science Fundamentals"},
]

learning_actions = [
    "student_login", "open_course_dashboard", "watch_video_lesson",
    "pause_video", "resume_video", "submit_assignment", "submit_quiz",
    "download_material", "post_comment", "complete_lesson", "student_logout",
]

device_types = ["mobile", "laptop", "tablet"]


def generate_event() -> dict:
    course = random.choice(course_catalog)
    return {
        "timestamp":                  datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "student_id":                 random.choice(student_ids),
        "course_id":                  course["course_id"],
        "course_name":                course["course_name"],
        "lesson_id":                  f"LESSON_{random.randint(1, 20)}",
        "action":                     random.choice(learning_actions),
        "device":                     random.choice(device_types),
        "study_duration_seconds":     random.randint(30, 1800),
        "lesson_progress_percentage": random.randint(0, 100),
        "activity_status":            "success",
    }


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode('utf-8'),
        key_serializer=lambda k: str(k).encode('utf-8') if k is not None else None,
    )


def run():
    producer = create_producer()
    print("=" * 60)
    print(" PRODUCER – E-Learning Real-time Event Generator")
    print(f" Kafka : {KAFKA_BOOTSTRAP_SERVERS} → topic: {TOPIC_NAME}")
    print(f" Interval: {INTERVAL_SECONDS}s/event | Ctrl+C để dừng")
    print("=" * 60)

    total = 0
    try:
        while True:
            event = generate_event()
            future = producer.send(
                TOPIC_NAME,
                key=str(event['student_id']),
                value=event,
            )
            meta = future.get(timeout=10)
            print(
                f"[KAFKA] partition={meta.partition} | offset={meta.offset:>5}"
                f" | {event['action']:<25} | student={event['student_id']}"
            )
            total += 1
            time.sleep(INTERVAL_SECONDS)
    except KeyboardInterrupt:
        print(f"\n[STOP] Đã gửi {total} events.")
    finally:
        producer.flush()
        producer.close()


if __name__ == '__main__':
    run()