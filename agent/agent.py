import time, requests, re
from langgraph.graph import StateGraph, END
from langgraphics import watch
from langchain_ollama import ChatOllama
from typing import TypedDict

class MonitorState(TypedDict):
    metrics_summary: str
    validation_errors: float
    anomalies: float
    prices: dict
    severity: str
    diagnosis: str

def fetch_metrics(state: MonitorState) -> MonitorState:
    resp = requests.get("http://localhost:8000/metrics", timeout=5)
    text = resp.text

    validation_errors = 0.0
    anomalies = 0.0
    m = re.search(r'pipeline_validation_errors_total\s+([\d\.]+)', text)
    if m:
        validation_errors = float(m.group(1))
    m = re.search(r'pipeline_anomalies_total\s+([\d\.]+)', text)
    if m:
        anomalies = float(m.group(1))

    prices = {}
    for coin in ["BTC", "ETH", "SOL"]:
        m = re.search(fr'{coin.lower()}_price_usd\s+([\d\.]+)', text)
        if m:
            prices[coin] = float(m.group(1))
        else:
            prices[coin] = 0.0

    price_lines = "\n".join([f"- {coin}: ${p:.2f}" for coin, p in prices.items()])
    summary = (
        f"Pipeline health snapshot:\n"
        f"- Validation errors (total): {validation_errors}\n"
        f"- Anomalies detected (total): {anomalies}\n"
        f"Latest prices (USD):\n{price_lines}"
    )

    return {
        "metrics_summary": summary,
        "validation_errors": validation_errors,
        "anomalies": anomalies,
        "prices": prices,
    }

def diagnose(state: MonitorState) -> MonitorState:
    if state["validation_errors"] > 0 or state["anomalies"] > 2:
        severity = "HIGH"
    else:
        severity = "NORMAL"

    llm = ChatOllama(model="deepseek-coder:6.7b", temperature=0.1)
    prompt = f"""You are a DataOps engineer monitoring a multi‑coin price pipeline.
Current pipeline metrics:
{state['metrics_summary']}

Severity has been automatically set to: {severity}
Write a ONE‑SENTENCE diagnosis explaining the current state of the pipeline.
Do NOT include the severity label – just the explanation."""
    result = llm.invoke(prompt).content.strip()

    # Send to dashboard
    try:
        requests.post("http://localhost:8001/agent-update", json={
            "severity": severity,
            "diagnosis": result,
            "updated_at": time.ctime()
        })
    except Exception:
        pass

    return {"severity": severity, "diagnosis": result}

builder = StateGraph(MonitorState)
builder.add_node("fetch_metrics", fetch_metrics)
builder.add_node("diagnose", diagnose)
builder.set_entry_point("fetch_metrics")
builder.add_edge("fetch_metrics", "diagnose")
builder.add_edge("diagnose", END)

graph = watch(builder.compile(), port=8764)

def monitor_loop():
    while True:
        state = {
            "metrics_summary": "",
            "validation_errors": 0.0,
            "anomalies": 0.0,
            "prices": {},
            "severity": "",
            "diagnosis": "",
        }
        result = graph.invoke(state)
        print(f"[{time.ctime()}] {result['severity']}: {result['diagnosis']}")
        time.sleep(30)

if __name__ == "__main__":
    monitor_loop()