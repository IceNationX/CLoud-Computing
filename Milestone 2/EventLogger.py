from google.cloud import pubsub_v1
import os
import time

# --- Configuration ---
project_id = "sofe4630u-ms1"
topic_id = "Image2Redis" 
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = "Auth.json"

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(project_id, topic_id)

def log_event(event_message):
    data = event_message.encode("utf-8")
    # We don't need an ordering_key because we are using messageId!
    future = publisher.publish(topic_path, data)
    message_id = future.result()
    print(f"📝 Log Sent: '{event_message}' | ID: {message_id}")
    time.sleep(1)

print("--- Starting Audit Log Test ---")
log_event("User Admin: Login Successful")
log_event("System: CPU Usage at 90%")
log_event("Security: Firewall Rule Updated")
print("--- Test Complete ---")