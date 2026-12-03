<div align="center">

# ChronoFlow Studio

[![Python](https://img.shields.io/badge/Python-3.10%2B-blue.svg?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=flat-square)](https://opensource.org/licenses/MIT)
[![AI Generated](https://img.shields.io/badge/AI%20Generated-Enterprise-purple.svg?style=flat-square)]()

*Interactive enterprise-grade web GUI dashboard for designing, simulating, and debugging distributed async event-driven pipelines with real-time node metrics and visual latency heatmaps.*

</div>

---

## 🏛️ Architecture Overview & Problem Statement

Modern distributed systems rely heavily on asynchronous event-driven architectures (EDA) to decouple services and handle high-throughput workloads. However, visualizing data flow, diagnosing event bottlenecks, and debugging race conditions across distributed queues and pub/sub topologies remain notoriously difficult using static logs alone.

**ChronoFlow Studio** solves this by providing a unified, real-time interactive graphical interface specifically engineered for asynchronous pipelines. It bridges the gap between infrastructure topology and runtime execution, allowing engineers to visually construct Directed Acyclic Graphs (DAGs) of event producers, consumers, and message brokers, simulate distributed workloads under custom load profiles, and isolate latency anomalies instantly.

---

## ✨ Features

* **Visual Pipeline Designer**: Drag-and-drop canvas interface to architect complex asynchronous topologies featuring event buses, worker pools, dead-letter queues (DLQs), and state stores.
* **Real-Time Node Telemetry**: Stream runtime execution metrics directly from live pipeline nodes, tracking throughput (msgs/sec), active worker concurrency, and error rates via WebSockets.
* **Dynamic Latency Heatmaps**: Overlay color-coded latency gradients across pipeline edges to immediately spot system bottlenecks, payload serialization delays, and queue starvation.
* **Interactive Event Simulation**: Execute deterministic replay and stress-testing simulations with adjustable throttling, packet dropping, and network jitter injection.
* **Advanced Step-Through Debugging**: Pause asynchronous event loops, inspect payload payloads in-flight, and step through downstream message propagation node-by-node.
* **Extensible Python Runtime**: Native Python core engine allowing custom event processors, custom metric exporters, and seamless integration with existing message brokers (Kafka, RabbitMQ, Redis).

---

## 🚀 Quick Start

### Prerequisites
* Python 3.10 or higher
* `pip` package manager
* Modern web browser (Chrome, Firefox, Edge, Safari)

### Installation

1. **Clone the repository:**
   ```bash
   git clone https://github.com/your-username/chronoflow-studio.git
   cd chronoflow-studio
   ```

2. **Create and activate a virtual environment:**
   ```bash
   python -m venv venv
   source venv/bin/activate  # On Windows: venv\Scripts\activate
   ```

3. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

### Usage

Launch the ChronoFlow Studio local server and GUI dashboard:

```bash
python gui_app.py
```

Once running, open your browser and navigate to **[http://127.0.0.1:8000](http://127.0.0.1:8000)** to access the visualizer workspace.

---

## 📊 Example Telemetry Output

```text
[202X-10-24 14:02:10.412] [INFO] [CoreEngine] Initializing ChronoFlow Studio v2.4.0-enterprise...
[202X-10-24 14:02:10.501] [INFO] [TopologyLoader] Loaded pipeline schema: 'payment_fulfillment_v3.json' (12 Nodes, 18 Edges)
[202X-10-24 14:02:10.655] [INFO] [EventBus] RabbitMQ exchange adapter connected successfully on amqp://localhost:5672
[202X-10-24 14:02:10.890] [INFO] [WebServer] FastAPI telemetry server running at http://127.0.0.1:8000
[202X-10-24 14:02:10.891] [INFO] [WebSocket] Client connected: session_id=uuid-9fa4-81cc

Launched visual GUI application window [Web UI Dashboard] on http://127.0.0.1:8000

[202X-10-24 14:03:15.220] [SIMULATION] [START] Executing load profile: 'Black Friday Spike' (Target: 5000 msgs/sec)
[202X-10-24 14:03:18.104] [METRICS] Node [WorkerPool-Auth] - Throughput: 4,892 msg/s | Latency (p99): 12.4ms | Status: HEALTHY
[202X-10-24 14:03:18.105] [METRICS] Node [EventBus-Ledger] - Throughput: 4,880 msg/s | Latency (p99): 84.1ms | Status: DEGRADED (High Queue Depth)
[202X-10-24 14:03:22.511] [ALERT] Latency threshold breached on edge [EventBus-Ledger -> StorageEngine]: p99 > 250ms. Heatmap updated.
```

---

## 📄 License

This project is licensed under the terms of the **MIT License**. See the [LICENSE](LICENSE) file for details.