import asyncio
import json
import aiohttp
import os
from datetime import date, timedelta

#Bronzer Layer Setup
bronze_path = "data/bronze"
os.makedirs(bronze_path, exist_ok=True)

# Request Operation Logic
semaphore = asyncio.Semaphore(5)  # 5 permits

# coroutine for fetch the API data
async def fetch_data(session, target_date):
    url = f"https://api.carbonintensity.org.uk/regional/intensity/{target_date}/pt24h"
    file_path = os.path.join(bronze_path, f"{target_date}.json") # for traceability

    if os.path.exists(file_path):
        return # skip existing file from downlaoding again
    
    async with semaphore: 
        for attempt in range(3): # try 3 times
            try:
                async with session.get(url, timeout=20) as response:
                    if response.status == 200:
                        data = await response.json()
                        # dump in the bronze layer
                        with open(file_path, "w") as f:
                            json.dump(data['data'], f)
                            print(f"Saved {target_date}")
                        return
                    elif response.status == 429:
                        print(f"Rate limited on {target_date}, waiting...")
                        await asyncio.sleep(5 * (attempt + 1))
                    else:
                        print(f"status failed {response.status} for {target_date}")
            except Exception as e:
                print(f"retry {attempt +1} for {target_date} due to {e}")
                await asyncio.sleep(2)
        print(f"Failed to fetch data for {target_date} after 3 attempts")

# Controller for our coroutine
async def run_extraction():
    start_date = date(2022, 1, 1)
    end_date = date(2024, 12, 31)
    current = start_date
    
    tasks = []
    # Apply rate limiting to reduce simultaneous connections (this ultimately prevents IP bans)
    connector = aiohttp.TCPConnector(limit=5) 
    async with aiohttp.ClientSession(connector=connector) as session:
        while current <= end_date:
            tasks.append(fetch_data(session, current))
            current += timedelta(days=1)
        await asyncio.gather(*tasks)

# To run: 
asyncio.run(run_extraction())

# To know the total number of JSON files in the bronze layer after extraction
json_count = len([f for f in os.listdir(bronze_path) 
                  if os.path.isfile(os.path.join(bronze_path, f)) 
                  and f.endswith('.json')])

print(f"Total JSON files: {json_count}")

