import json, time, threading
from confluent_kafka import Producer, Consumer
import requests as http_requests          # for dashboard POST
from prometheus_client import start_http_server, Counter, Histogram, Gauge

# -------- Prometheus Metrics ----------
validation_errors = Counter('pipeline_validation_errors_total', 'Invalid messages')
transformation_latency = Histogram('pipeline_transformation_latency_seconds', 'Time to transform a message')
anomalies_detected = Counter('pipeline_anomalies_total', 'Price anomalies detected (any coin)')

btc_price = Gauge('btc_price_usd', 'BTC price in USD')
eth_price = Gauge('eth_price_usd', 'ETH price in USD')
sol_price = Gauge('sol_price_usd', 'SOL price in USD')

price_gauges = {"BTC": btc_price, "ETH": eth_price, "SOL": sol_price}

# -------- Kafka helpers ----------
producer = Producer({'bootstrap.servers': 'localhost:9092'})

def create_consumer(topic, group_id):
    c = Consumer({
        'bootstrap.servers': 'localhost:9092',
        'group.id': group_id,
        'auto.offset.reset': 'earliest'
    })
    c.subscribe([topic])
    return c

# -------- Global alert text for dashboard ----------
last_alert_text = None

# -------- Stage 1: Producer (CoinGecko, 60s interval, 3 coins) ----------
COINGECKO_URL = "https://api.coingecko.com/api/v3/simple/price?ids=bitcoin,ethereum,solana&vs_currencies=usd"

def producer_loop():
    """Fetch real-time prices from CoinGecko every 60s."""
    global last_alert_text
    while True:
        try:
            resp = http_requests.get(COINGECKO_URL, timeout=10)
            data = resp.json()
            coin_map = {"bitcoin": "BTC", "ethereum": "ETH", "solana": "SOL"}
            prices_now = {}
            for api_id, symbol in coin_map.items():
                if api_id in data and "usd" in data[api_id]:
                    price = data[api_id]["usd"]
                    if symbol in price_gauges:
                        price_gauges[symbol].set(price)
                    prices_now[symbol] = price
                    msg = {"coin": symbol, "price_usd": price, "timestamp": time.time()}
                    producer.produce('raw-prices', value=json.dumps(msg))
                    print(f"Fetched {symbol}: ${price:.2f}")   # keep for debugging
            producer.flush()

            # Send update to dashboard
            try:
                http_requests.post("http://localhost:8001/pipeline-update", json={
                    "prices": prices_now,
                    "fetched_at": time.ctime(),
                    # (using internal ._value.get() – demo only)
                    "validation_errors": validation_errors._value.get(),
                    "anomalies_total": anomalies_detected._value.get(),
                    "last_alert": last_alert_text
                })
            except Exception:
                pass   # dashboard may be off
        except Exception as e:
            print(f"Producer error: {e}")
        time.sleep(60)

# -------- Stage 2: Validation ----------
def validation_loop():
    consumer = create_consumer('raw-prices', 'validators')
    while True:
        msg = consumer.poll(1.0)
        if msg is None or msg.value() is None:
            continue
        try:
            data = json.loads(msg.value())
            if "coin" in data and "price_usd" in data:
                producer.produce('valid-prices', json.dumps(data).encode('utf-8'))
                producer.flush()
            else:
                validation_errors.inc()
        except (json.JSONDecodeError, TypeError):
            validation_errors.inc()

# -------- Stage 3: Transformation ----------
def transformation_loop():
    consumer = create_consumer('valid-prices', 'transformers')
    while True:
        msg = consumer.poll(1.0)
        if msg is None or msg.value() is None:
            continue
        start = time.time()
        try:
            data = json.loads(msg.value())
            producer.produce('enriched-prices', json.dumps(data).encode('utf-8'))
            producer.flush()
            transformation_latency.observe(time.time() - start)
        except Exception:
            validation_errors.inc()

# -------- Stage 4: Anomaly detection (per coin) ----------
window_size = 20
price_history = {}

def anomaly_loop():
    global last_alert_text
    consumer = create_consumer('enriched-prices', 'anomaly-detectors')
    while True:
        msg = consumer.poll(1.0)
        if msg is None or msg.value() is None:
            continue
        try:
            data = json.loads(msg.value())
            coin = data["coin"]
            price = data["price_usd"]
            if coin not in price_history:
                price_history[coin] = []
            price_history[coin].append(price)
            if len(price_history[coin]) > window_size:
                price_history[coin].pop(0)

            if len(price_history[coin]) >= window_size:
                recent = price_history[coin]
                avg = sum(recent) / window_size
                variance = sum((p - avg) ** 2 for p in recent) / (window_size - 1)
                std = variance ** 0.5 if variance > 0 else 0
                if std > 0 and abs(price - avg) > 2 * std:
                    anomalies_detected.inc()
                    alert_msg = f"{coin} ${price:.2f} vs avg ${avg:.2f} (std ${std:.2f})"
                    last_alert_text = alert_msg
                    producer.produce('alerts', json.dumps({
                        "coin": coin, "price": price, "avg": avg, "std": std
                    }).encode('utf-8'))
                    producer.flush()
                    print(f"Anomaly! {alert_msg}")
        except Exception as e:
            print(f"Anomaly loop error: {e}")

# -------- Start all threads ----------
if __name__ == '__main__':
    start_http_server(8000)
    print("Pipeline started, metrics on :8000")
    threads = [
        threading.Thread(target=producer_loop, daemon=True),
        threading.Thread(target=validation_loop, daemon=True),
        threading.Thread(target=transformation_loop, daemon=True),
        threading.Thread(target=anomaly_loop, daemon=True),
    ]
    for t in threads:
        t.start()
    try:
        while True:
            time.sleep(10)
    except KeyboardInterrupt:
        print("Shutting down pipeline.")