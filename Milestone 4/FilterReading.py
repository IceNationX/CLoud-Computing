import json
from google.cloud import pubsub_v1

# Project configuration
project_id = "sofe4630u-lab3-487121"
input_subscription = "smart-meter-raw-sub"
output_topic = "smart-meter-filtered"

publisher = pubsub_v1.PublisherClient()
subscriber = pubsub_v1.SubscriberClient()
topic_path = publisher.topic_path(project_id, output_topic)
subscription_path = subscriber.subscription_path(project_id, input_subscription)

def callback(message):
    try:
        data = json.loads(message.data)
        # Requirement: Eliminate records with missing measurements (None)
        if all(value is not None for value in data.values()):
            print(f"Valid data received: {data}")
            publisher.publish(topic_path, json.dumps(data).encode("utf-8"))
        else:
            print(f"Filtering out invalid record: {data}")
        message.ack()
    except Exception as e:
        print(f"Error processing message: {e}")
        message.nack()

print(f"FilterReading service is active on {subscription_path}...")
streaming_pull_future = subscriber.subscribe(subscription_path, callback=callback)
try:
    streaming_pull_future.result()
except KeyboardInterrupt:
    streaming_pull_future.cancel()
EOF
