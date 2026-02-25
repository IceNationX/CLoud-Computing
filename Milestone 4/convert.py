import json
from google.cloud import pubsub_v1

# Project configuration
project_id = "sofe4630u-lab3-487121"
input_subscription = "smart-meter-filtered-sub"
output_topic = "smart-meter-final"

publisher = pubsub_v1.PublisherClient()
subscriber = pubsub_v1.SubscriberClient()
topic_path = publisher.topic_path(project_id, output_topic)
subscription_path = subscriber.subscription_path(project_id, input_subscription)

def callback(message):
    try:
        data = json.loads(message.data)
        
        # Pressure Conversion: kPa to psi (P/6.895)
        if 'pressure' in data:
            data['pressure_psi'] = round(data['pressure'] / 6.895, 2)
            
        # Temperature Conversion: Celsius to Fahrenheit (T*1.8 + 32)
        if 'temperature' in data:
            data['temperature_f'] = round((data['temperature'] * 1.8) + 32, 2)
            
        print(f"Converted Record: {data}")
        publisher.publish(topic_path, json.dumps(data).encode("utf-8"))
        message.ack()
    except Exception as e:
        print(f"Error processing conversion: {e}")
        message.nack()

print(f"ConvertReading service is active on {subscription_path}...")
streaming_pull_future = subscriber.subscribe(subscription_path, callback=callback)
try:
    streaming_pull_future.result()
except KeyboardInterrupt:
    streaming_pull_future.cancel()
EOF