import json
import time
import random
import os
import uuid
from datetime import datetime
from faker import Faker

fake = Faker()

# Configuration
DATA_DIR = "data/raw"
CLICKS_DIR = os.path.join(DATA_DIR, "clicks")
CONVERSIONS_DIR = os.path.join(DATA_DIR, "conversions")

os.makedirs(CLICKS_DIR, exist_ok=True)
os.makedirs(CONVERSIONS_DIR, exist_ok=True)

def generate_click():
    return {
        "event_time": datetime.now().isoformat(),
        "ip_address": fake.ipv4(),
        "campaign_id": random.choice(["cmp_1", "cmp_2", "cmp_3"]),
        "user_id": str(uuid.uuid4()),
        "ad_id": f"ad_{random.randint(1, 100)}",
        "browser": random.choice(["Chrome", "Firefox", "Safari", "Edge"]),
        "os": random.choice(["Windows", "MacOS", "Linux", "iOS", "Android"])
    }

def generate_conversion(user_id, ad_id):
    return {
        "event_time": datetime.now().isoformat(),
        "user_id": user_id,
        "ad_id": ad_id,
        "value": round(random.uniform(10.0, 500.0), 2),
        "currency": "USD"
    }

def generate_data():
    print("Starting data generation stream...")
    recent_clicks = [] # Keep track of recent clicks to generate conversions

    while True:
        # Generate a batch of clicks
        clicks = []
        for _ in range(random.randint(1, 10)):
            click = generate_click()
            clicks.append(click)
            recent_clicks.append(click)
            
            # Simple Bot Simulation: High velocity IP
            if random.random() < 0.05: # 5% chance of bot burst
                bot_ip = click['ip_address']
                for _ in range(20): # Burst of 20 clicks
                    bot_click = generate_click()
                    bot_click['ip_address'] = bot_ip
                    clicks.append(bot_click)

        # Write clicks to file
        timestamp = int(time.time() * 1000)
        with open(f"{CLICKS_DIR}/clicks_{timestamp}.json", "w") as f:
            for click in clicks:
                f.write(json.dumps(click) + "\n")
        
        print(f"Generated {len(clicks)} clicks.")

        # Generate conversions (delayed)
        if recent_clicks and random.random() < 0.3: # 30% chance to process conversions
            conversions = []
            # Pick a random previous click to convert
            num_conversions = random.randint(0, min(5, len(recent_clicks)))
            for _ in range(num_conversions):
                if not recent_clicks: break
                click = recent_clicks.pop(0) # Oldest clicks convert first-ish
                if random.random() < 0.1: # 10% conversion rate
                    conversion = generate_conversion(click['user_id'], click['ad_id'])
                    conversions.append(conversion)
            
            if conversions:
                with open(f"{CONVERSIONS_DIR}/conversions_{timestamp}.json", "w") as f:
                    for conv in conversions:
                        f.write(json.dumps(conv) + "\n")
                print(f"Generated {len(conversions)} conversions.")

        # Keep recent_clicks buffer manageable
        if len(recent_clicks) > 1000:
            recent_clicks = recent_clicks[-500:]

        time.sleep(2) # Sleep to simulate stream

if __name__ == "__main__":
    generate_data()
