# 🔍 GIẢI THÍCH CHI TIẾT CÁC HÀM TRONG processor_kpi.py

## 📋 **1. KHAI BÁO VÀ CONSTANTS**

### **Constants:**
```python
BROKER = "localhost:19092"        # Kafka broker address
RAW_TOPIC = "idfm.raw"            # Topic input (raw data)
KPI_TOPIC = "idfm.kpi"            # Topic output (processed KPI)

WINDOW_SIZE_SEC = 60              # Cửa sổ thời gian: 1 phút
GRACE_SEC = 30                    # Thời gian chờ: 30 giây
FLUSH_INTERVAL_SEC = 1.0          # Tần suất check: 1 giây
```

**Giải thích:**
- `WINDOW_SIZE_SEC = 60`: Mỗi cửa sổ xử lý data trong 60 giây
- `GRACE_SEC = 30`: Đợi thêm 30 giây để data đến muộn
- `FLUSH_INTERVAL_SEC = 1.0`: Mỗi 1 giây check xem có cửa sổ nào cần emit không

### **Global State:**
```python
# State: windows[(line, window_start_sec)] = {vehicles:set, sum_delay:int, cnt:int, max_delay:int}
windows = defaultdict(lambda: {"vehicles": set(), "sum_delay": 0, "cnt": 0, "max_delay": 0})

# Metrics để track data quality
metrics = {
    "total_records": 0,
    "valid_records": 0,
    "invalid_records": 0,
    "validation_errors": defaultdict(int),
    "last_stats_time": time.time()
}
```

**Ví dụ windows state:**
```python
windows = {
    ("M1", 1703123400): {  # Line M1, window start 10:00:00
        "vehicles": {"veh-1", "veh-2", "veh-3"},  # 3 vehicles
        "sum_delay": 360,                          # Tổng delay: 360 giây
        "cnt": 3,                                  # 3 records
        "max_delay": 150                           # Delay tối đa: 150 giây
    },
    ("M4", 1703123400): {  # Line M4, cùng window
        "vehicles": {"veh-4", "veh-5"},
        "sum_delay": 240,
        "cnt": 2,
        "max_delay": 120
    }
}
```

---

## 🔧 **2. HÀM floor_window()**

### **Mục đích:** Align timestamp về đầu cửa sổ thời gian

```python
def floor_window(ts_sec: int, size=WINDOW_SIZE_SEC) -> int:
    """Align timestamp (sec) to window start (sec)."""
    return (ts_sec // size) * size
```

**Ví dụ:**
```python
# Input: timestamp = 1703123456 (10:00:56)
# Window size = 60 giây
# Output: 1703123400 (10:00:00)

floor_window(1703123456, 60)
# = (1703123456 // 60) * 60
# = 28352057 * 60
# = 1703123400

# Tương tự:
floor_window(1703123499, 60)  # 10:00:59 → 10:00:00
floor_window(1703123500, 60)  # 10:01:00 → 10:01:00
floor_window(1703123501, 60)  # 10:01:01 → 10:01:00
```

**Tại sao cần hàm này?**
- Đảm bảo tất cả data trong cùng 1 phút được nhóm lại
- Tạo key duy nhất cho mỗi cửa sổ: `(line, window_start)`

---

## ✅ **3. HÀM validate_record()**

### **Mục đích:** Kiểm tra data có hợp lệ không

```python
def validate_record(record: Dict[str, Any]) -> Tuple[bool, Optional[str]]:
    """Validate một record và trả về (is_valid, error_reason)"""
```

### **3.1 Kiểm tra Required Fields:**
```python
required_fields = ["line", "vehicle_id", "delay_sec"]
for field in required_fields:
    if field not in record:
        return False, f"missing_field_{field}"
```

**Ví dụ:**
```python
# Input 1: Valid record
record1 = {
    "line": "M1",
    "vehicle_id": "veh-123",
    "delay_sec": 120
}
# Output: (True, None)

# Input 2: Missing field
record2 = {
    "line": "M1",
    "vehicle_id": "veh-123"
    # Thiếu "delay_sec"
}
# Output: (False, "missing_field_delay_sec")
```

### **3.2 Kiểm tra Data Types:**
```python
# Line phải là string không rỗng
if not isinstance(line, str) or not line.strip():
    return False, "invalid_line_type_or_empty"

# Vehicle_id phải là string không rỗng
if not isinstance(vehicle_id, str) or not vehicle_id.strip():
    return False, "invalid_vehicle_id_type_or_empty"

# Delay_sec phải là số
if not isinstance(delay_sec, (int, float)):
    return False, "invalid_delay_type"
```

**Ví dụ:**
```python
# Input 1: Valid types
record1 = {
    "line": "M1",           # str
    "vehicle_id": "veh-123", # str
    "delay_sec": 120         # int
}
# Output: (True, None)

# Input 2: Invalid types
record2 = {
    "line": 12345,          # int thay vì str
    "vehicle_id": None,      # None thay vì str
    "delay_sec": "late"     # str thay vì int
}
# Output: (False, "invalid_line_type_or_empty")
```

### **3.3 Kiểm tra Range Values:**
```python
# Delay không được âm quá nhiều
if delay_sec < -60:
    return False, "delay_too_negative"

# Delay không được quá lớn
if delay_sec > 86400:
    return False, "delay_too_large"
```

**Ví dụ:**
```python
# Input 1: Valid range
record1 = {"delay_sec": 120}  # 2 phút
# Output: (True, None)

# Input 2: Too negative
record2 = {"delay_sec": -100}  # -100 giây
# Output: (False, "delay_too_negative")

# Input 3: Too large
record3 = {"delay_sec": 100000}  # 100,000 giây
# Output: (False, "delay_too_large")
```

### **3.4 Kiểm tra Timestamp:**
```python
if "event_ts" in record:
    event_ts = record["event_ts"]
    current_ts = time.time() * 1000
    
    # Không được trong tương lai quá xa
    if event_ts > current_ts + 3600000:  # +1 giờ
        return False, "event_ts_too_future"
    
    # Không được quá cũ
    if event_ts < current_ts - 86400000:  # -1 ngày
        return False, "event_ts_too_old"
```

**Ví dụ:**
```python
current_time = 1703123456789  # Bây giờ

# Input 1: Valid timestamp
record1 = {"event_ts": 1703123456789}  # Bây giờ
# Output: (True, None)

# Input 2: Future timestamp
record2 = {"event_ts": 1703127056789}  # +1 giờ
# Output: (False, "event_ts_too_future")

# Input 3: Old timestamp
record3 = {"event_ts": 1703037056789}  # -1 ngày
# Output: (False, "event_ts_too_old")
```

### **3.5 Kiểm tra Coordinates:**
```python
if "lat" in record and "lon" in record:
    lat = record["lat"]
    lon = record["lon"]
    
    # Tọa độ phải hợp lệ
    if not (-90 <= lat <= 90) or not (-180 <= lon <= 180):
        return False, "coordinates_out_of_range"
    
    # Tọa độ phải trong Paris
    if not (48.5 <= lat <= 49.0) or not (2.0 <= lon <= 2.8):
        return False, "coordinates_outside_paris"
```

**Ví dụ:**
```python
# Input 1: Valid Paris coordinates
record1 = {"lat": 48.8566, "lon": 2.3522}  # Paris
# Output: (True, None)

# Input 2: Invalid coordinates
record2 = {"lat": 200, "lon": 300}  # Ngoài phạm vi
# Output: (False, "coordinates_out_of_range")

# Input 3: Outside Paris
record3 = {"lat": 40.7128, "lon": -74.0060}  # New York
# Output: (False, "coordinates_outside_paris")
```

---

## 📊 **4. HÀM log_validation_stats()**

### **Mục đích:** Log thống kê data quality mỗi 15 giây

```python
def log_validation_stats():
    """Log thống kê validation mỗi 15 giây"""
    now = time.time()
    if now - metrics["last_stats_time"] >= 15:
        total = metrics["total_records"]
        valid = metrics["valid_records"]
        invalid = metrics["invalid_records"]
        
        if total > 0:
            valid_rate = (valid / total) * 100
            invalid_rate = (invalid / total) * 100
            
            print(f"\n=== Data Quality Stats (1-min windows) ===")
            print(f"Total records: {total}")
            print(f"Valid records: {valid} ({valid_rate:.1f}%)")
            print(f"Invalid records: {invalid} ({invalid_rate:.1f}%)")
            
            if metrics["validation_errors"]:
                print("Top validation errors:")
                sorted_errors = sorted(metrics["validation_errors"].items(), 
                                     key=lambda x: x[1], reverse=True)
                for error, count in sorted_errors[:5]:
                    print(f"  {error}: {count}")
            print("=====================================\n")
        
        metrics["last_stats_time"] = now
```

**Ví dụ output:**
```
=== Data Quality Stats (1-min windows) ===
Total records: 100
Valid records: 70 (70.0%)
Invalid records: 30 (30.0%)
Top validation errors:
  missing_field_line: 8
  invalid_delay_type: 6
  delay_too_negative: 5
  coordinates_out_of_range: 4
  invalid_line_type_or_empty: 3
=====================================
```

---

## 📤 **5. HÀM emit_window()**

### **Mục đích:** Emit KPI data cho một cửa sổ hoàn thành

```python
def emit_window(producer: Producer, line: str, win_start: int, state: dict):
    win_end = win_start + WINDOW_SIZE_SEC
    cnt = state["cnt"]
    avg_delay = (state["sum_delay"] / cnt) if cnt else 0.0
    
    payload = {
        "line": line,
        "window_start": datetime.fromtimestamp(win_start, tz=timezone.utc).isoformat(),
        "window_end": datetime.fromtimestamp(win_end, tz=timezone.utc).isoformat(),
        "active_vehicles": len(state["vehicles"]),
        "avg_delay_sec": avg_delay,
        "max_delay_sec": state["max_delay"],
        "emitted_ts": int(time.time() * 1000),
    }
    producer.produce(KPI_TOPIC, json.dumps(payload))
    print(f"📤 EMITTED KPI: {line} - {cnt} records, avg_delay={avg_delay:.1f}s, vehicles={len(state['vehicles'])}")
```

**Ví dụ:**
```python
# Input
line = "M1"
win_start = 1703123400  # 10:00:00
state = {
    "vehicles": {"veh-1", "veh-2", "veh-3"},
    "sum_delay": 360,
    "cnt": 3,
    "max_delay": 150
}

# Output KPI
payload = {
    "line": "M1",
    "window_start": "2023-12-21T10:00:00+00:00",
    "window_end": "2023-12-21T10:01:00+00:00",
    "active_vehicles": 3,
    "avg_delay_sec": 120.0,  # 360/3
    "max_delay_sec": 150,
    "emitted_ts": 1703123456789
}

# Console output
# 📤 EMITTED KPI: M1 - 3 records, avg_delay=120.0s, vehicles=3
```

---

## 🚀 **6. HÀM main()**

### **Mục đích:** Main processing loop

### **6.1 Setup Consumer và Producer:**
```python
def main():
    # Consumer
    c = Consumer({
        "bootstrap.servers": BROKER,
        "group.id": "idfm-kpi-cg",
        "auto.offset.reset": "latest",
        "enable.partition.eof": False
    })
    c.subscribe([RAW_TOPIC])

    # Producer
    p = Producer({"bootstrap.servers": BROKER})
    last_flush = time.time()
```

### **6.2 Main Processing Loop:**
```python
while True:
    msg = c.poll(0.2)  # Poll message từ Kafka
    now_sec = int(time.time())

    if msg is not None:
        if msg.error():
            pass  # Skip errors
        else:
            metrics["total_records"] += 1
            
            try:
                # Parse JSON
                rec = json.loads(msg.value())
                
                # Validate record
                is_valid, error_reason = validate_record(rec)
                
                if not is_valid:
                    metrics["invalid_records"] += 1
                    metrics["validation_errors"][error_reason] += 1
                    continue
                
                # Record hợp lệ
                metrics["valid_records"] += 1
                
                # Extract data
                line = rec["line"]
                veh = rec["vehicle_id"]
                delay = int(rec["delay_sec"])
                
                # Calculate window
                event_ts_ms = rec.get("event_ts")
                evt_sec = int(event_ts_ms // 1000) if event_ts_ms else now_sec
                win_start = floor_window(evt_sec)

                # Update window state
                key = (line, win_start)
                st = windows[key]
                st["vehicles"].add(veh)
                st["sum_delay"] += delay
                st["cnt"] += 1
                if delay > st["max_delay"]:
                    st["max_delay"] = delay
                    
            except json.JSONDecodeError as e:
                metrics["invalid_records"] += 1
                metrics["validation_errors"]["json_parse_error"] += 1
            except Exception as e:
                metrics["invalid_records"] += 1
                metrics["validation_errors"]["processing_error"] += 1
```

### **6.3 Window Emission Logic:**
```python
    # Periodic flush: emit windows that are complete
    if time.time() - last_flush >= FLUSH_INTERVAL_SEC:
        safe_before = now_sec - GRACE_SEC
        to_delete = []
        
        if windows:  # Chỉ log khi có windows
            print(f"🔍 Checking {len(windows)} windows, safe_before={safe_before}")
        
        for (line, win_start), st in windows.items():
            win_end = win_start + WINDOW_SIZE_SEC
            # window complete when its end < safe_before
            if win_end < safe_before:
                emit_window(p, line, win_start, st)
                to_delete.append((line, win_start))
            else:
                print(f"⏳ Window {line} not ready: win_end={win_end} >= safe_before={safe_before}")
        
        for k in to_delete:
            del windows[k]
        p.flush(0)  # non-blocking flush
        last_flush = time.time()
        
        # Log validation stats periodically
        log_validation_stats()
```

---

## 🎯 **TÓM LẠI CÁC HÀM:**

### **1. floor_window()**: Align timestamp về đầu cửa sổ
### **2. validate_record()**: Kiểm tra data quality
### **3. log_validation_stats()**: Log thống kê mỗi 15 giây
### **4. emit_window()**: Emit KPI data
### **5. main()**: Main processing loop

**Mỗi hàm có vai trò riêng trong pipeline xử lý stream data!** 🚀
