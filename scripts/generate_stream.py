import json
import random
import time
import uuid
from datetime import datetime
from pathlib import Path

import pandas as pd

out_dir = Path("data/stream")
out_dir.mkdir(parents=True, exist_ok=True)

customers = pd.read_csv("data/olist_customers_dataset.csv")["customer_id"].tolist()
products = pd.read_csv("data/olist_products_dataset.csv")["product_id"].tolist()

for batch in range(10):
    events = []
    for _ in range(5):
        events.append({
            "event_id": str(uuid.uuid4()),
            "customer_id": random.choice(customers),
            "product_id": random.choice(products),
            "price": round(random.uniform(10, 500), 2),
            "event_time": datetime.now().isoformat(),
        })
    file = out_dir / f"orders_{datetime.now():%Y%m%d_%H%M%S}.json"
    file.write_text(json.dumps(events))
    print(f"Wrote {file.name}")
    time.sleep(3)