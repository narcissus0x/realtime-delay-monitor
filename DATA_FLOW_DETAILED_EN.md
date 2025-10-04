# Detailed Data Flow Explanation

## 🔄 Complete Data Journey: From Generation to Visualization

This document provides a step-by-step explanation of how data flows through the real-time transport analytics system, from initial generation to final visualization.

## 📊 Data Flow Overview

```
1. Data Generation → 2. Kafka Ingestion → 3. Stream Processing → 4. KPI Calculation → 5. Visualization
     ↓                    ↓                    ↓                    ↓                    ↓
Mock/Dirty Producer → Raw Topic → Validation → Aggregation → Dashboard Display
```

## 🎯 Step 1: Data Generation

### Mock Producer (`mock_producer.py`)
```python
# Generate clean, realistic data
record = {
    "event_ts": int(time.time() * 1000),  # Current timestamp in milliseconds
    "line": "M1",                         # Transport line
    "vehicle_id": "veh-123",              # Vehicle identifier
    "lat": 48.85,                         # Latitude (Paris coordinates)
    "lon": 2.34,                          # Longitude (Paris coordinates)
    "delay_sec": 120                      # Delay in seconds
}
```

### Dirty Producer (`dirty_producer.py`)
```python
# Generate various types of invalid data
dirty_types = [
    "missing_fields",      # Missing required fields
    "invalid_types",       # Wrong data types
    "out_of_range",       # Values outside valid range
    "malformed_json",     # Invalid JSON format
    "future_timestamp",   # Timestamps in the future
    "invalid_coordinates"  # Coordinates outside Paris
]
```

### Data Serialization
```python
# Convert Python dict to JSON string
json_str = json.dumps(record)
# Result: '{"event_ts": 1234567890, "line": "M1", "vehicle_id": "veh-123", ...}'
```

## 🚀 Step 2: Kafka Ingestion

### Producer Configuration
```python
producer = Producer({
    "bootstrap.servers": "localhost:19092"  # Kafka broker address
})
```

### Message Publishing
```python
# Send message to Kafka topic
producer.produce("idfm.raw", json_str)
producer.flush()  # Ensure message is sent
```

### Kafka Topic Structure
- **Topic Name**: `idfm.raw`
- **Partitions**: 1 (default)
- **Replication Factor**: 1 (single broker)
- **Message Format**: JSON string
- **Key**: None (round-robin distribution)

## ⚙️ Step 3: Stream Processing

### Consumer Setup
```python
consumer = Consumer({
    "bootstrap.servers": "localhost:19092",
    "group.id": "idfm-kpi-cg",           # Consumer group
    "auto.offset.reset": "latest",       # Start from latest messages
    "enable.partition.eof": False        # Don't stop at partition end
})
consumer.subscribe(["idfm.raw"])  # Subscribe to raw topic
```

### Message Consumption
```python
# Poll for messages
msg = consumer.poll(0.2)  # 200ms timeout
if msg is not None:
    # Extract message value (JSON string)
    json_str = msg.value().decode('utf-8')
    # Parse JSON to Python dict
    record = json.loads(json_str)
```

## 🔍 Step 4: Data Validation

### Validation Rules
```python
def validate_record(record):
    # 1. Check required fields
    required_fields = ["line", "vehicle_id", "delay_sec"]
    for field in required_fields:
        if field not in record:
            return False, f"missing_field_{field}"
    
    # 2. Check data types
    if not isinstance(record["line"], str):
        return False, "invalid_line_type"
    
    # 3. Check value ranges
    if record["delay_sec"] < -60:
        return False, "delay_too_negative"
    
    # 4. Check coordinates
    if "lat" in record and "lon" in record:
        if not (48.5 <= record["lat"] <= 49.0):
            return False, "coordinates_outside_paris"
    
    return True, None
```

### Validation Process
```python
# Validate each record
is_valid, error_reason = validate_record(record)

if not is_valid:
    # Filter out invalid data
    metrics["invalid_records"] += 1
    metrics["validation_errors"][error_reason] += 1
    continue  # Skip processing

# Process valid data
metrics["valid_records"] += 1
```

## 📈 Step 5: KPI Calculation

### Window Management
```python
# Define window parameters
WINDOW_SIZE_SEC = 60      # 1 minute windows
GRACE_SEC = 30            # 30 seconds grace period
FLUSH_INTERVAL_SEC = 1.0  # Check every second

# Calculate window start time
def floor_window(ts_sec, size=WINDOW_SIZE_SEC):
    return (ts_sec // size) * size

# Example: timestamp 1234567890 -> window start 1234567860
window_start = floor_window(1234567890)
```

### State Management
```python
# Store window state
windows = defaultdict(lambda: {
    "vehicles": set(),      # Unique vehicles in window
    "sum_delay": 0,         # Sum of all delays
    "cnt": 0,               # Number of records
    "max_delay": 0          # Maximum delay
})

# Update window state
key = (line, window_start)
state = windows[key]
state["vehicles"].add(vehicle_id)
state["sum_delay"] += delay_sec
state["cnt"] += 1
state["max_delay"] = max(state["max_delay"], delay_sec)
```

### KPI Aggregation
```python
# Calculate KPIs for completed windows
def emit_window(producer, line, win_start, state):
    win_end = win_start + WINDOW_SIZE_SEC
    cnt = state["cnt"]
    avg_delay = (state["sum_delay"] / cnt) if cnt else 0.0
    
    kpi_payload = {
        "line": line,
        "window_start": datetime.fromtimestamp(win_start, tz=timezone.utc).isoformat(),
        "window_end": datetime.fromtimestamp(win_end, tz=timezone.utc).isoformat(),
        "active_vehicles": len(state["vehicles"]),
        "avg_delay_sec": avg_delay,
        "max_delay_sec": state["max_delay"],
        "emitted_ts": int(time.time() * 1000)
    }
    
    # Send KPI to Kafka
    producer.produce("idfm.kpi", json.dumps(kpi_payload))
```

## 📊 Step 6: KPI Publishing

### KPI Producer
```python
kpi_producer = Producer({"bootstrap.servers": "localhost:19092"})

# Publish KPI data
kpi_producer.produce("idfm.kpi", json.dumps(kpi_payload))
kpi_producer.flush()
```

### KPI Topic Structure
- **Topic Name**: `idfm.kpi`
- **Message Format**: JSON string
- **Content**: Aggregated KPIs per line per window
- **Frequency**: Every 1 minute (when windows complete)

## 🎨 Step 7: Dashboard Visualization

### KPI Consumer
```python
# Dashboard consumer
consumer = Consumer({
    "bootstrap.servers": "localhost:19092",
    "group.id": "dashboard-cg",
    "auto.offset.reset": "latest"
})
consumer.subscribe(["idfm.kpi"])
```

### Data Processing
```python
# Collect KPI messages
msgs = []
for _ in range(100):  # Poll up to 100 messages
    msg = consumer.poll(0.01)  # 10ms timeout
    if msg is None:
        break
    if msg.error():
        continue
    try:
        msgs.append(json.loads(msg.value()))
    except Exception:
        pass

# Convert to DataFrame
df = pd.DataFrame(msgs)
```

### Visualization Components
```python
# 1. Bar Chart
st.bar_chart(df.set_index("line")["avg_delay_sec"])

# 2. Data Table
st.dataframe(df[["line", "window_start", "window_end", 
                "active_vehicles", "avg_delay_sec", "max_delay_sec"]])

# 3. Performance Rankings
delay_ranking = df.sort_values("avg_delay_sec", ascending=False)
for _, row in delay_ranking.iterrows():
    delay_sec = row["avg_delay_sec"]
    if delay_sec > 300:
        status = "🚨 CRITICAL"
    elif delay_sec > 120:
        status = "⚠️ POOR"
    else:
        status = "✅ GOOD"
    st.markdown(f"**{row['line']}**: {delay_sec:.0f}s - {status}")

# 4. Alerts
critical_delays = df[df["avg_delay_sec"] > 300]
if not critical_delays.empty:
    for _, row in critical_delays.iterrows():
        st.error(f"🚨 **{row['line']}**: Average delay {row['avg_delay_sec']:.0f}s - URGENT INTERVENTION NEEDED!")
```

## 🔄 Step 8: Real-time Updates

### Auto-refresh Mechanism
```python
# Dashboard auto-refresh
REFRESH_SEC = 2  # Refresh every 2 seconds

while True:
    # Poll for new KPI data
    msgs = []
    for _ in range(100):
        msg = consumer.poll(0.01)
        if msg is None:
            break
        if msg.error():
            continue
        try:
            msgs.append(json.loads(msg.value()))
        except Exception:
            pass
    
    # Update dashboard
    if msgs:
        st.session_state.buf.extend(msgs)
        st.session_state.buf = st.session_state.buf[-500:]  # Keep last 500 records
    
    # Refresh UI
    time.sleep(REFRESH_SEC)
    st.rerun()
```

## 📊 Data Quality Metrics

### Validation Statistics
```python
# Track data quality
metrics = {
    "total_records": 0,      # Total messages received
    "valid_records": 0,       # Successfully processed
    "invalid_records": 0,     # Filtered out
    "validation_errors": defaultdict(int)  # Error breakdown
}

# Log statistics every 15 seconds
def log_validation_stats():
    total = metrics["total_records"]
    valid = metrics["valid_records"]
    invalid = metrics["invalid_records"]
    
    if total > 0:
        valid_rate = (valid / total) * 100
        invalid_rate = (invalid / total) * 100
        
        print(f"=== Data Quality Stats ===")
        print(f"Total records: {total}")
        print(f"Valid records: {valid} ({valid_rate:.1f}%)")
        print(f"Invalid records: {invalid} ({invalid_rate:.1f}%)")
        
        if metrics["validation_errors"]:
            print("Top validation errors:")
            sorted_errors = sorted(metrics["validation_errors"].items(), 
                                 key=lambda x: x[1], reverse=True)
            for error, count in sorted_errors[:5]:
                print(f"  {error}: {count}")
```

## 🎯 Performance Considerations

### Window Processing
- **Window Size**: 1 minute (configurable)
- **Grace Period**: 30 seconds (allows late data)
- **Flush Interval**: 1 second (check for completed windows)
- **Total Wait Time**: ~1.5 minutes for first KPI

### Memory Management
- **Window State**: Stored in memory (defaultdict)
- **Buffer Size**: Limited to 500 records in dashboard
- **Cleanup**: Completed windows are deleted after emission

### Error Handling
- **JSON Parsing**: Graceful handling of malformed JSON
- **Validation Errors**: Categorized and tracked
- **Connection Errors**: Automatic retry mechanisms
- **Graceful Shutdown**: Cleanup on interruption

## 🔍 Debugging and Monitoring

### Logging
```python
# Processor logs
print(f"📨 Received message #{metrics['total_records']}")
print(f"📤 EMITTED KPI: {line} - {cnt} records, avg_delay={avg_delay:.1f}s")
print(f"🔍 Checking {len(windows)} windows, safe_before={safe_before}")

# Dashboard logs
print(f"📊 Dashboard updated with {len(msgs)} new KPIs")
print(f"📈 Total KPIs in buffer: {len(st.session_state.buf)}")
```

### Monitoring Points
1. **Producer**: Message generation rate
2. **Kafka**: Topic activity and lag
3. **Processor**: Validation statistics and window processing
4. **Dashboard**: KPI consumption and UI updates

## 🎓 Key Learning Points

### Data Engineering Concepts
- **Stream Processing**: Real-time data processing
- **Data Validation**: Quality assurance techniques
- **Window Aggregation**: Time-based data grouping
- **State Management**: Maintaining processing state

### System Design Patterns
- **Producer-Consumer**: Asynchronous message processing
- **Event Sourcing**: Event-driven architecture
- **CQRS**: Command Query Responsibility Segregation
- **Microservices**: Service-oriented architecture

### Real-time Analytics
- **Tumbling Windows**: Fixed-size time windows
- **Grace Periods**: Handling late-arriving data
- **Backpressure**: Managing data flow rates
- **Monitoring**: Observability and alerting

This detailed flow demonstrates how modern data engineering practices enable real-time analytics with robust data quality assurance and comprehensive monitoring capabilities.
