import json
import random
import uuid
from datetime import datetime, timedelta
import time


NUM_RECORDS = 500000
OUTPUT_FILE = "ecommerce_behavior_logs.json"

PLATFORMS = ["iOS", "Android", "Web", "MiniProgram"]
EVENT_TYPES = ["page_view", "click", "add_to_cart", "purchase"]

def generate_mock_data(num_records, filename):
    print(f"Generating {num_records} ecommerce behavior logs...")
    start_time = time.time()
    
    with open(filename, 'w', encoding='utf-8') as f:
        for i in range(num_records):
            # intentionally create a skewed distribution of user_9999
            if random.random() < 0.15:
                user_id = "User_9999"
            else:
                user_id = f"User_{random.randint(1, 50000)}"

            # intentionally create dirty data/null values   
            if random.random() < 0.05:
                user_id = None
              
            product_id = f"Item_{random.randint(1, 1000)}"
            if random.random() < 0.1:
                product_id = None

            # simulate time: random time in the last 30 days
            random_days_ago = random.randint(0, 30)
            random_minutes_ago = random.randint(0, 1440)
            event_time = datetime.now() - timedelta(days=random_days_ago, minutes=random_minutes_ago)

            # assemble single JSON log
            record = {
                "log_id": str(uuid.uuid4()),                    # unique log ID
                "user_id": user_id,                             # user ID (may be skewed, may be null)
                "session_id": str(uuid.uuid4())[:8],            # session ID
                "event_type": random.choices(EVENT_TYPES, weights=[0.6, 0.2, 0.15, 0.05])[0], # according to the real conversion funnel probability
                "product_id": product_id,                       # product ID
                "platform": random.choice(PLATFORMS),           # operating system
                "event_time": event_time.strftime("%Y-%m-%d %H:%M:%S") # event time
            }

            f.write(json.dumps(record) + "\n")
            
            if (i + 1) % 100000 == 0:
                print(f"generated {i + 1} records...")

    end_time = time.time()
    print(f"Time taken: {end_time - start_time:.2f} seconds")

if __name__ == "__main__":
    generate_mock_data(NUM_RECORDS, OUTPUT_FILE)