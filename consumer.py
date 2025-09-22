import json
import boto3
import time

# Initialize Kinesis client
kinesis_client = boto3.client('kinesis', region_name='ap-south-1')

# Name of the stream we are reading from
STREAM_NAME = "ncpl"

def get_records():
    # 1. Describe the stream to get its shards
    stream_description = kinesis_client.describe_stream(StreamName=STREAM_NAME)
    shards = stream_description['StreamDescription']['Shards']
    
    # 2. Iterate through all shards (for a stream with multiple shards)
    for shard in shards:
        shard_id = shard['ShardId']
        
        # 3. Get a shard iterator for the TRIM_HORIZON position (oldest available record)
        shard_iterator_response = kinesis_client.get_shard_iterator(
            StreamName=STREAM_NAME,
            ShardId=shard_id,
            ShardIteratorType='TRIM_HORIZON' # Start from the oldest record
            # Use 'LATEST' to only read new data arriving from now on
        )
        shard_iterator = shard_iterator_response['ShardIterator']
        
        print(f"Reading from shard: {shard_id}")
        
        # 4. Poll the shard for new records in a loop
        while True:
            try:
                # Get records from the current shard iterator position
                records_response = kinesis_client.get_records(
                    ShardIterator=shard_iterator,
                    Limit=10 # Maximum number of records to return per call
                )
                
                # Process the records
                records = records_response['Records']
                if records:
                    print(f"\nReceived {len(records)} records from shard {shard_id}:")
                    for record in records:
                        # The data is base64-encoded bytes, so we need to decode it
                        data_bytes = record['Data']
                        data_str = data_bytes.decode('utf-8')
                        data_json = json.loads(data_str)
                        
                        print(f"PartitionKey: {record['PartitionKey']}, Data: {data_json}")
                else:
                    # No records in this batch
                    print(".", end="", flush=True) # Print a dot to show it's alive
                
                # Get the next shard iterator for the next call
                shard_iterator = records_response['NextShardIterator']
                
                # Wait for a second before the next poll to avoid throttling
                time.sleep(1)
                
            except Exception as e:
                print(f"\nAn error occurred: {e}")
                break

if __name__ == "__main__":
    get_records()