"""Optional transport adapter: replay synthetic event files to an authorized Kafka topic."""
import argparse
import json
from pathlib import Path

def publish_events(broker,topic,inbox):
    from kafka import KafkaProducer
    producer=KafkaProducer(bootstrap_servers=broker,acks="all",retries=5,
                           key_serializer=lambda x:x.encode(),value_serializer=lambda x:json.dumps(x).encode())
    submitted=0
    try:
        for path in sorted(Path(inbox).glob("batch_*.jsonl")):
            for line in path.read_text().splitlines():
                event=json.loads(line)
                # Producer does not guarantee exactly-once transport; downstream event
                # IDs and source versions are deliberately used for deduplication.
                producer.send(topic,key=str(event.get("transaction_id","invalid")),value=event).get(timeout=30)
                submitted+=1
        producer.flush(timeout=30)
    finally:
        producer.close()
    return submitted

if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--broker",required=True);p.add_argument("--topic",required=True);p.add_argument("--inbox",default="work/source/inbox")
    a=p.parse_args();print("Published events:",publish_events(a.broker,a.topic,a.inbox))
