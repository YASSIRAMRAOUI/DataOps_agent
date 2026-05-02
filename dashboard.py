import json, asyncio
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse
from sse_starlette.sse import EventSourceResponse
import uvicorn

app = FastAPI()

latest_pipeline = {
    "prices": {"BTC": 0.0, "ETH": 0.0, "SOL": 0.0},
    "fetched_at": "",
    "validation_errors": 0,
    "anomalies_total": 0,
    "last_alert": None
}

latest_agent = {
    "severity": "NORMAL",
    "diagnosis": "Waiting for agent...",
    "updated_at": ""
}

sse_clients = []

@app.post("/pipeline-update")
async def pipeline_update(data: dict):
    global latest_pipeline
    latest_pipeline = data
    for client in sse_clients:
        await client.put({"event": "pipeline", "data": json.dumps(data)})
    return {"ok": True}

@app.post("/agent-update")
async def agent_update(data: dict):
    global latest_agent
    latest_agent = data
    for client in sse_clients:
        await client.put({"event": "agent", "data": json.dumps(data)})
    return {"ok": True}

@app.get("/events")
async def sse(request: Request):
    async def event_generator():
        q = asyncio.Queue()
        sse_clients.append(q)
        try:
            # Send initial state
            yield {"event": "init", "data": json.dumps({"pipeline": latest_pipeline, "agent": latest_agent})}
            while True:
                if await request.is_disconnected():
                    break
                try:
                    msg = await asyncio.wait_for(q.get(), timeout=25)
                    yield msg
                except asyncio.TimeoutError:
                    yield {"event": "ping", "data": "keepalive"}
        finally:
            sse_clients.remove(q)

    return EventSourceResponse(event_generator())

@app.get("/", response_class=HTMLResponse)
async def index():
    return """
    <!DOCTYPE html>
    <html lang="en">
    <head>
        <meta charset="UTF-8">
        <title>DataOps Dashboard</title>
        <style>
            body { font-family: 'Segoe UI', sans-serif; background: #1e1e2f; color: #eee; padding: 20px; }
            .section { background: #2a2a40; border-radius: 10px; padding: 20px; margin: 15px 0; }
            .price-grid { display: grid; grid-template-columns: repeat(3, 1fr); gap: 20px; }
            .price-card { background: #3b3b55; border-radius: 8px; padding: 15px; text-align: center; }
            .price-card h2 { margin: 0; font-size: 1.2rem; color: #ffb86c; }
            .price-card .price { font-size: 2rem; color: #50fa7b; font-weight: bold; }
            .alert-box { background: #ff5555; color: white; padding: 10px; border-radius: 5px; margin: 10px 0; }
            .HIGH { color: #ff5555; font-weight: bold; }
            .NORMAL { color: #50fa7b; font-weight: bold; }
        </style>
    </head>
    <body>
        <h1>📊 DataOps Monitor</h1>
        <div class="section">
            <h2>💰 Real‑time Prices</h2>
            <div class="price-grid" id="price-container"></div>
            <div id="fetched-at" style="font-size:0.8rem; color:#aaa;"></div>
        </div>
        <div class="section">
            <h2>🧪 Agent Diagnosis</h2>
            Severity: <span id="severity" class="NORMAL">NORMAL</span><br>
            <span id="diagnosis"></span>
            <div id="agent-updated" style="font-size:0.8rem; color:#aaa;"></div>
        </div>
        <div class="section">
            <h2>📈 Pipeline Health</h2>
            Validation Errors: <span id="val-errors">0</span><br>
            Total Anomalies: <span id="anomalies">0</span>
            <div id="last-alert"></div>
        </div>
        <script>
            const es = new EventSource("/events");
            es.addEventListener("init", e => { const d = JSON.parse(e.data); updatePipeline(d.pipeline); updateAgent(d.agent); });
            es.addEventListener("pipeline", e => updatePipeline(JSON.parse(e.data)));
            es.addEventListener("agent", e => updateAgent(JSON.parse(e.data)));

            function updatePipeline(data) {
                const container = document.getElementById("price-container");
                const prices = data.prices || {};
                let html = "";
                for (const [coin, price] of Object.entries(prices)) {
                    html += `<div class="price-card"><h2>${coin}</h2><div class="price">$${Number(price).toLocaleString('en-US',{minimumFractionDigits:2})}</div></div>`;
                }
                container.innerHTML = html;
                document.getElementById("fetched-at").innerText = data.fetched_at ? `Last fetch: ${data.fetched_at}` : "";
                document.getElementById("val-errors").innerText = data.validation_errors || 0;
                document.getElementById("anomalies").innerText = data.anomalies_total || 0;
                const alertDiv = document.getElementById("last-alert");
                alertDiv.innerHTML = data.last_alert ? `<div class="alert-box">⚠️ ${data.last_alert}</div>` : "";
            }

            function updateAgent(data) {
                document.getElementById("severity").innerText = data.severity || "NORMAL";
                document.getElementById("severity").className = data.severity === "HIGH" ? "HIGH" : "NORMAL";
                document.getElementById("diagnosis").innerText = data.diagnosis || "";
                document.getElementById("agent-updated").innerText = data.updated_at ? `Updated: ${data.updated_at}` : "";
            }
        </script>
    </body>
    </html>
    """

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8001, log_level="warning")