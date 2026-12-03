import os
import sys
import json
import time
import asyncio
import random
import threading
from typing import Dict, List, Any
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTML5Response, JSONResponse
import uvicorn

app = FastAPI(title="ChronoFlow Studio")

# State Management for Pipeline Simulation
PIPELINE_STATE = {
    "running": False,
    "speed": 1.0,
    "nodes": [
        {"id": "node_1", "name": "API Gateway", "type": "ingress", "status": "idle", "latency": 12, "throughput": 1200, "errors": 0, "x": 100, "y": 150},
        {"id": "node_2", "name": "Auth Service", "type": "processor", "status": "idle", "latency": 45, "throughput": 1150, "errors": 2, "x": 320, "y": 150},
        {"id": "node_3", "name": "Event Bus (Kafka)", "type": "broker", "status": "idle", "latency": 8, "throughput": 3400, "errors": 0, "x": 540, "y": 150},
        {"id": "node_4", "name": "Worker Pool Alpha", "type": "worker", "status": "idle", "latency": 180, "throughput": 800, "errors": 5, "x": 760, "y": 80},
        {"id": "node_5", "name": "Worker Pool Beta", "type": "worker", "status": "idle", "latency": 240, "throughput": 600, "errors": 12, "x": 760, "y": 220},
        {"id": "node_6", "name": "Data Lake (S3)", "type": "storage", "status": "idle", "latency": 95, "throughput": 1400, "errors": 1, "x": 980, "y": 150}
    ],
    "edges": [
        {"from": "node_1", "to": "node_2"},
        {"from": "node_2", "to": "node_3"},
        {"from": "node_3", "to": "node_4"},
        {"from": "node_3", "to": "node_5"},
        {"from": "node_4", "to": "node_6"},
        {"from": "node_5", "to": "node_6"}
    ],
    "logs": []
}

CONNECTED_CLIENTS: List[WebSocket] = []

HTML_DASHBOARD = """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <title>ChronoFlow Studio - Asynchronous Pipeline Visualizer</title>
    <style>
        :root {
            --bg-primary: #0f172a;
            --bg-secondary: #1e293b;
            --bg-tertiary: #334155;
            --accent: #38bdf8;
            --accent-glow: rgba(56, 189, 248, 0.3);
            --success: #22c55e;
            --warning: #f59e0b;
            --danger: #ef4444;
            --text-main: #f8fafc;
            --text-muted: #94a3b8;
            --border: #475569;
        }
        * { box-sizing: border-box; margin: 0; padding: 0; font-family: 'Segoe UI', system-ui, -apple-system, sans-serif; }
        body { background-color: var(--bg-primary); color: var(--text-main); height: 100vh; display: flex; flex-direction: column; overflow: hidden; }
        
        header {
            height: 60px; background-color: var(--bg-secondary); border-bottom: 1px solid var(--border);
            display: flex; align-items: center; justify-content: space-between; padding: 0 20px;
        }
        .logo-area { display: flex; align-items: center; gap: 12px; }
        .logo-icon { width: 36px; height: 36px; background: linear-gradient(135deg, #38bdf8, #818cf8); border-radius: 8px; display: flex; align-items: center; justify-content: center; font-weight: bold; font-size: 18px; color: #fff; box-shadow: 0 0 15px var(--accent-glow); }
        .logo-title h1 { font-size: 18px; font-weight: 600; letter-spacing: 0.5px; }
        .logo-title span { font-size: 11px; color: var(--text-muted); }

        .toolbar { display: flex; gap: 10px; align-items: center; }
        .btn {
            background-color: var(--bg-tertiary); color: var(--text-main); border: 1px solid var(--border);
            padding: 8px 16px; border-radius: 6px; cursor: pointer; font-size: 13px; font-weight: 500; transition: all 0.2s;
            display: flex; align-items: center; gap: 6px;
        }
        .btn:hover { background-color: var(--border); border-color: var(--accent); }
        .btn-primary { background-color: var(--accent); color: var(--bg-primary); border: none; font-weight: 600; }
        .btn-primary:hover { background-color: #0ea5e9; box-shadow: 0 0 12px var(--accent-glow); }
        .btn-danger { background-color: rgba(239, 68, 68, 0.2); color: #fca5a5; border-color: var(--danger); }
        .btn-danger:hover { background-color: var(--danger); color: white; }

        .main-layout { display: grid; grid-template-columns: 320px 1fr 380px; height: calc(100vh - 60px); }
        
        .panel { background-color: var(--bg-secondary); border-right: 1px solid var(--border); display: flex; flex-direction: column; overflow: hidden; }
        .panel-right { border-right: none; border-left: 1px solid var(--border); }
        .panel-header { padding: 15px; font-size: 14px; font-weight: 600; border-bottom: 1px solid var(--border); display: flex; justify-content: space-between; align-items: center; background-color: rgba(0,0,0,0.1); }
        .panel-body { padding: 15px; overflow-y: auto; flex: 1; }

        .metric-card {
            background-color: var(--bg-primary); border: 1px solid var(--border); border-radius: 8px; padding: 12px; margin-bottom: 10px;
        }
        .metric-label { font-size: 11px; color: var(--text-muted); text-transform: uppercase; letter-spacing: 0.5px; }
        .metric-value { font-size: 20px; font-weight: 700; margin-top: 4px; color: var(--accent); }
        
        .canvas-container { position: relative; background-color: var(--bg-primary); overflow: hidden; display: flex; align-items: center; justify-content: center; }
        svg { width: 100%; height: 100%; }

        .node-group { cursor: pointer; transition: filter 0.2s; }
        .node-group:hover { filter: brightness(1.2); }
        .node-rect { fill: var(--bg-secondary); stroke: var(--border); stroke-width: 2; rx: 8; }
        .node-rect.active { stroke: var(--accent); filter: drop-shadow(0 0 8px var(--accent-glow)); }
        .node-rect.error { stroke: var(--danger); }
        .node-title { fill: var(--text-main); font-size: 13px; font-weight: 600; }
        .node-sub { fill: var(--text-muted); font-size: 10px; }
        .edge-line { stroke: var(--border); stroke-width: 2; fill: none; stroke-dasharray: 4; animation: flow 20s linear infinite; }
        @keyframes flow { from { stroke-dashoffset: 1000; } to { stroke-dashoffset: 0; } }

        .log-container { background-color: var(--bg-primary); border-radius: 6px; padding: 8px; font-family: monospace; font-size: 11px; height: 100%; overflow-y: auto; display: flex; flex-direction: column; gap: 4px; }
        .log-entry { padding: 4px 6px; border-radius: 4px; background: rgba(255,255,255,0.02); border-left: 3px solid var(--border); }
        .log-info { border-left-color: var(--accent); }
        .log-warn { border-left-color: var(--warning); }
        .log-error { border-left-color: var(--danger); background: rgba(239,68,68,0.05); }

        .heatmap-grid { display: grid; grid-template-columns: repeat(2, 1fr); gap: 8px; }
        .heatmap-box { background: var(--bg-primary); padding: 10px; border-radius: 6px; border: 1px solid var(--border); text-align: center; }
        .heatmap-val { font-size: 16px; font-weight: bold; margin-top: 4px; }

        .status-badge { display: inline-block; width: 8px; height: 8px; border-radius: 50%; background: var(--success); }
        .status-badge.stopped { background: var(--danger); }
    </style>
</head>
<body>
    <header>
        <div class="logo-area">
            <div class="logo-icon">CF</div>
            <div class="logo-title">
                <h1>ChronoFlow Studio</h1>
                <span>Async Pipeline Visualizer v2.4</span>
            </div>
        </div>
        <div class="toolbar">
            <span id="status-indicator" style="font-size: 12px; color: var(--text-muted); display:flex; align-items:center; gap:6px;"><span class="status-badge stopped" id="badge-dot"></span> System Idle</span>
            <button class="btn btn-primary" id="btn-toggle" onclick="toggleSimulation()">▶ Start Pipeline</button>
            <button class="btn" onclick="resetMetrics()">↺ Reset</button>
            <button class="btn btn-danger" onclick="injectSpike()">⚡ Inject Traffic Spike</button>
        </div>
    </header>

    <div class="main-layout">
        <!-- Left Panel: Metrics & Controls -->
        <div class="panel">
            <div class="panel-header">Global Telemetry</div>
            <div class="panel-body">
                <div class="metric-card">
                    <div class="metric-label">Total Events Processed</div>
                    <div class="metric-value" id="m-total">0</div>
                </div>
                <div class="metric-card">
                    <div class="metric-label">Throughput (Events/sec)</div>
                    <div class="metric-value" id="m-throughput">0</div>
                </div>
                <div class="metric-card">
                    <div class="metric-label">Average Latency</div>
                    <div class="metric-value" id="m-latency">0 ms</div>
                </div>
                <div class="metric-card">
                    <div class="metric-label">Pipeline Error Rate</div>
                    <div class="metric-value" id="m-errors" style="color: var(--danger)">0.0%</div>
                </div>

                <div style="margin-top: 20px;">
                    <div class="panel-header" style="padding: 8px 0; border: none; background: none;">Latency Heatmap</div>
                    <div class="heatmap-grid" id="heatmap-container">
                        <!-- Dynamically populated -->
                    </div>
                </div>
            </div>
        </div>

        <!-- Center Panel: Interactive Visualizer Canvas -->
        <div class="canvas-container">
            <svg id="pipeline-canvas">
                <defs>
                    <marker id="arrow" viewBox="0 0 10 10" refX="22" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
                        <path d="M 0 0 L 10 5 L 0 10 z" fill="var(--border)"></path>
                    </marker>
                </defs>
                <g id="edges-layer"></g>
                <g id="nodes-layer"></g>
            </svg>
        </div>

        <!-- Right Panel: Diagnostics & Console Logs -->
        <div class="panel panel-right">
            <div class="panel-header">Pipeline Debugger & Logs</div>
            <div class="panel-body" style="padding: 10px;">
                <div class="log-container" id="log-console">
                    <div class="log-entry log-info">[System] ChronoFlow initialized. Waiting for pipeline start.</div>
                </div>
            </div>
        </div>
    </div>

    <script>
        let ws = null;
        let pipelineData = null;

        function connectWS() {
            const protocol = location.protocol === 'https:' ? 'wss://' : 'ws://';
            ws = new WebSocket(protocol + location.host + '/ws');
            
            ws.onmessage = function(event) {
                const msg = JSON.parse(event.data);
                if (msg.type === 'state_update') {
                    pipelineData = msg.data;
                    renderUI();
                }
            };
            
            ws.onclose = function() {
                setTimeout(connectWS, 2000);
            };
        }

        function toggleSimulation() {
            fetch('/api/toggle', {method: 'POST'})
                .then(res => res.json()).then(data => {
                    const btn = document.getElementById('btn-toggle');
                    const dot = document.getElementById('badge-dot');
                    const ind = document.getElementById('status-indicator');
                    if (data.running) {
                        btn.innerText = '⏸ Pause Pipeline';
                        btn.className = 'btn btn-danger';
                        dot.className = 'status-badge';
                        ind.innerHTML = '<span class="status-badge"></span> Pipeline Active';
                    } else {
                        btn.innerText = '▶ Start Pipeline';
                        btn.className = 'btn btn-primary';
                        dot.className = 'status-badge stopped';
                        ind.innerHTML = '<span class="status-badge stopped"></span> System Idle';
                    }
                });
        }

        function resetMetrics() {
            fetch('/api/reset', {method: 'POST'});
        }

        function injectSpike() {
            fetch('/api/spike', {method: 'POST'});
        }

        function renderUI() {
            if (!pipelineData) return;
            
            // Render Metrics
            let totalEvents = pipelineData.nodes.reduce((acc, n) => acc + n.throughput, 0);
            let avgLat = Math.round(pipelineData.nodes.reduce((acc, n) => acc + n.latency, 0) / pipelineData.nodes.length);
            let totalErr = pipelineData.nodes.reduce((acc, n) => acc + n.errors, 0);

            document.getElementById('m-total').innerText = (totalEvents * 15).toLocaleString();
            document.getElementById('m-throughput').innerText = totalEvents;
            document.getElementById('m-latency').innerText = avgLat + ' ms';
            document.getElementById('m-errors').innerText = ((totalErr / (totalEvents || 1)) * 100).toFixed(1) + '%';

            // Render Canvas Nodes & Edges
            const edgesLayer = document.getElementById('edges-layer');
            const nodesLayer = document.getElementById('nodes-layer');
            const heatmapContainer = document.getElementById('heatmap-container');

            edgesLayer.innerHTML = '';
            nodesLayer.innerHTML = '';
            heatmapContainer.innerHTML = '';

            const nodeMap = {};
            pipelineData.nodes.forEach(n => nodeMap[n.id] = n);

            pipelineData.edges.forEach(e => {
                const fromNode = nodeMap[e.from];
                const toNode = nodeMap[e.to];
                if (fromNode && toNode) {
                    const line = document.createElementNS('http://www.w3.org/2000/svg', 'path');
                    const d = `M ${fromNode.x + 90} ${fromNode.y + 30} C ${fromNode.x + 150} ${fromNode.y + 30}, ${toNode.x - 60} ${toNode.y + 30}, ${toNode.x} ${toNode.y + 30}`;
                    line.setAttribute('d', d);
                    line.setAttribute('class', 'edge-line');
                    if (pipelineData.running) line.style.animationPlayState = 'running';
                    else line.style.animationPlayState = 'paused';
                    edgesLayer.appendChild(line);
                }
            });

            pipelineData.nodes.forEach(n => {
                const g = document.createElementNS('http://www.w3.org/2000/svg', 'g');
                g.setAttribute('transform', `translate(${n.x}, ${n.y})`);
                g.setAttribute('class', 'node-group');

                const rect = document.createElementNS('http://www.w3.org/2000/svg', 'rect');
                rect.setAttribute('width', '180');
                rect.setAttribute('height', '60');
                rect.setAttribute('class', 'node-rect' + (n.errors > 10 ? ' error' : (n.status === 'processing' ? ' active' : '')));

                const text = document.createElementNS('http://www.w3.org/2000/svg', 'text');
                text.setAttribute('x', '15');
                text.setAttribute('y', '24');
                text.setAttribute('class', 'node-title');
                text.textContent = n.name;

                const sub = document.createElementNS('http://www.w3.org/2000/svg', 'text');
                sub.setAttribute('x', '15');
                sub.setAttribute('y', '42');
                sub.setAttribute('class', 'node-sub');
                sub.textContent = `${n.latency}ms | ${n.throughput} req/s`;

                g.appendChild(rect);
                g.appendChild(text);
                g.appendChild(sub);
                nodesLayer.appendChild(g);

                // Heatmap Box
                const heatBox = document.createElement('div');
                heatBox.className = 'heatmap-box';
                let heatColor = 'var(--success)';
                if (n.latency > 150) heatColor = 'var(--warning)';
                if (n.latency > 220) heatColor = 'var(--danger)';
                heatBox.innerHTML = `<div class="metric-label">${n.name}</div><div class="heatmap-val" style="color: ${heatColor}">${n.latency} ms</div>`;
                heatmapContainer.appendChild(heatBox);
            });

            // Render Logs
            const consoleDiv = document.getElementById('log-console');
            consoleDiv.innerHTML = '';
            pipelineData.logs.slice(-30).forEach(log => {
                const entry = document.createElement('div');
                entry.className = `log-entry log-${log.level}`;
                entry.innerText = `[${log.time}] ${log.msg}`;
                consoleDiv.appendChild(entry);
            });
            consoleDiv.scrollTop = consoleDiv.scrollHeight;
        }

        connectWS();
    </script>
</body>
</html>
""

def add_log(msg: str, level: str = "info") -> None:
    timestamp = time.strftime("%H:%M:%S")
    PIPELINE_STATE["logs"].append({"time": timestamp, "msg": msg, "level": level})
    if len(PIPELINE_STATE["logs"]) > 100:
        PIPELINE_STATE["logs"].pop(0)

async def simulation_loop():
    while True:
        if PIPELINE_STATE["running"]:
            for node in PIPELINE_STATE["nodes"]:
                node["status"] = "processing"
                # Fluctuate metrics slightly
                jitter = random.randint(-5, 5)
                node["latency"] = max(5, node["latency"] + jitter)
                node["throughput"] = max(100, node["throughput"] + random.randint(-20, 20))
                
                if random.random() < 0.05:
                    node["errors"] += 1
                    add_log(f"Error encountered in {node['name']}: timeout exception", "error")

            # Broadcast state
            payload = json.dumps({"type": "state_update", "data": PIPELINE_STATE})
            for client in list(CONNECTED_CLIENTS):
                try:
                    await client.send_text(payload)
                except:
                    CONNECTED_CLIENTS.remove(client)
                    
        await asyncio.sleep(0.8)

@app.on_event("startup")
async def startup_event():
    add_log("ChronoFlow Studio backend engine successfully initiated.", "info")
    asyncio.create_task(simulation_loop())

@app.get("/")
async def get_dashboard():
    return HTML5Response(HTML_DASHBOARD)

@app.post("/api/toggle")
async def toggle_pipeline():
    PIPELINE_STATE["running"] = not PIPELINE_STATE["running"]
    state_str = "started" if PIPELINE_STATE["running"] else "paused"
    add_log(f"Pipeline execution {state_str} by user operator.", "info")
    return {"running": PIPELINE_STATE["running"]}

@app.post(/api/reset")
async def reset_pipeline():
    for node in PIPELINE_STATE["nodes"]:
        node["errors"] = 0
        node["status"] = "idle"
    add_log("Pipeline metrics and error counters reset.", "warn")
    return {"status": "reset"}

@app.post("/api/spike")
async def inject_traffic_spike():
    for node in PIPELINE_STATE["nodes"]:
        node["latency"] += random.randint(80, 150)
        node["throughput"] += random.randint(500, 1000)
    add_log("⚡ Traffic spike injected! Latency and throughput surge registered across cluster.", "warn")
    return {"status": "spike_injected"}

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    CONNECTED_CLIENTS.append(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        if websocket in CONNECTED_CLIENTS:
            CONNECTED_CLIENTS.remove(websocket)

if __name__ == "__main__":
    print("============================================================")
    print("🚀 ChronoFlow Studio: Asynchronous Event Pipeline Visualizer")
    print("🌐 Graphical Dashboard launching at http://127.0.0.1:8000")
    print("============================================================")
    uvicorn.run(app, host="127.0.0.1", port=8000, log_level="warning")
