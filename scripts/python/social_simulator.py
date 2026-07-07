import json, random, time, uuid
from datetime import datetime
from kafka import KafkaProducer

USERS = [str(uuid.uuid4()) for _ in range(110)]
POSTS = [{"post_id": str(uuid.uuid4()), "creator_id": random.choice(USERS)} for _ in range(510)]
HASHTAGS = ['#bigdata', '#dataengineering', '#pyspark', '#snowflake', '#viral']
TYPES = ['POST_CREATED', 'LIKE', 'COMMENT', 'SHARE', 'FOLLOW', 'VIDEO_VIEW']

try:
    producer = KafkaProducer(bootstrap_servers=['localhost:9092'], value_serializer=lambda v: json.dumps(v).encode('utf-8'))
    print(" Connected to Kafka.")
except Exception:
    print(" Run Mode: Dry-Run (Printing only)")
    producer = None

try:
    while True:
        if random.random() < 0.01:
            p = random.choice(POSTS)
            for _ in range(70):
                producer.send('social_media_events', {"event_id": str(uuid.uuid4()), "event_type": "LIKE", "user_id": random.choice(USERS), "target_id": p["post_id"], "timestamp": datetime.utcnow().isoformat() + "Z", "payload": {"is_viral": True}}) if producer else None

        t = random.choice(TYPES)
        evt = {"event_id": str(uuid.uuid4()), "event_type": t, "user_id": random.choice(USERS), "timestamp": datetime.utcnow().isoformat() + "Z"}
        
        if t == 'POST_CREATED':
            evt["target_id"] = str(uuid.uuid4())
            evt["payload"] = {"content_type": random.choice(['TEXT', 'VIDEO']), "hashtags": random.sample(HASHTAGS, 2)}
        else:
            chosen = random.choice(POSTS)
            evt["target_id"] = chosen["post_id"]
            evt["payload"] = {"creator_id": chosen["creator_id"]}

        producer.send('social_media_events', evt) if producer else print(json.dumps(evt, indent=2))
        time.sleep(0.05)

except KeyboardInterrupt:
    print("\n Simulator stopped.")