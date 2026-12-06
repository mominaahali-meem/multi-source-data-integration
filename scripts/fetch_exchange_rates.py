import requests
import pandas as pd

url = "https://api.frankfurter.dev/v1/2016-09-01..2018-10-31"
params = {"base": "BRL", "symbols": "USD"}

response = requests.get(url, params=params, timeout=30)
response.raise_for_status()
data = response.json()["rates"]

df = pd.DataFrame(
    [{"date": d, "brl_to_usd": r["USD"]} for d, r in data.items()]
)
df.to_csv("data/exchange_rates.csv", index=False)
print(f"Saved {len(df)} daily rates")