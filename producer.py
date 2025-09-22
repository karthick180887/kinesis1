import json
import boto3
import time
from datetime import datetime
import random

# Initialize Kinesis client
kinesis_client = boto3.client('kinesis', region_name='ap-south-1') # Change region as needed

# Name of the stream we are sending data to
STREAM_NAME = "ncpl"

def send_data_to_kinesis():
    # Sample data to send
    temperature_values = [20.5, 21.3, 22.1, 23.8, 20.9, 24.4, 25.0, 19.7]
    
    for i in range(20): # Send 20 records
        # Create a sample payload
        payload = {
            "sensor_id": f"sensor-{random.randint(1, 5)}",
            "temperature": random.choice(temperature_values),
            "timestamp": datetime.now().isoformat()
        }
        
        # Convert the payload to JSON bytes
        data = json.dumps(payload)
        
        # Send the data to Kinesis
        try:
            response = kinesis_client.put_record(
                StreamName=STREAM_NAME,
                Data=data,
                PartitionKey=payload["sensor_id"] # Using sensor_id as partition key
            )
            print(f"Record sent. SequenceNumber: {response['SequenceNumber']}, Data: {data}")
        except Exception as e:
            print(f"Error sending record: {e}")
        
        # Wait for 1 second before sending the next record
        time.sleep(1)

if __name__ == "__main__":
    send_data_to_kinesis()