# processor_kpi.py  -- confluent-kafka version with data validation
import time
import math
import orjson as json
from datetime import datetime, timezone
from collections import defaultdict
from typing import Dict, Any, Optional, Tuple

from confluent_kafka import Consumer, Producer

BROKER = "localhost:19092"        # host <-> Kafka EXTERNAL port
RAW_TOPIC = "idfm.raw"
KPI_TOPIC = "idfm.kpi"

WINDOW_SIZE_SEC = 60              # 1 minute instead of 5 minutes
GRACE_SEC = 30                    # 30 seconds instead of 2 minutes
FLUSH_INTERVAL_SEC = 1.0          # how often to check & emit

# State: windows[(line, window_start_sec)] = {vehicles:set, sum_delay:int, cnt:int, max_delay:int}
windows = defaultdict(lambda: {"vehicles": set(), "sum_delay": 0, "cnt": 0, "max_delay": 0})

# Metrics to track data quality
metrics = {
    "total_records": 0,
    "valid_records": 0,
    "invalid_records": 0,
    "validation_errors": defaultdict(int),
    "last_stats_time": time.time()
}

def floor_window(ts_sec: int, size=WINDOW_SIZE_SEC) -> int:
    """Align timestamp (sec) to window start (sec)."""
    return (ts_sec // size) * size

def validate_record(record: Dict[str, Any]) -> Tuple[bool, Optional[str]]:
    """
    Validate a record and return (is_valid, error_reason)
    """
    # Check required fields
    required_fields = ["line", "vehicle_id", "delay_sec"]
    for field in required_fields:
        if field not in record:
            return False, f"missing_field_{field}"
    
    # Check data types
    try:
        line = record["line"]
        vehicle_id = record["vehicle_id"]
        delay_sec = record["delay_sec"]
        
        # Line must be non-empty string
        if not isinstance(line, str) or not line.strip():
            return False, "invalid_line_type_or_empty"
        
        # Vehicle_id must be non-empty string
        if not isinstance(vehicle_id, str) or not vehicle_id.strip():
            return False, "invalid_vehicle_id_type_or_empty"
        
        # Delay_sec must be number
        if not isinstance(delay_sec, (int, float)):
            return False, "invalid_delay_type"
        
        # Delay cannot be too negative (allow some negative due to rounding)
        if delay_sec < -60:
            return False, "delay_too_negative"
        
        # Delay cannot be too large (more than 1 day)
        if delay_sec > 86400:
            return False, "delay_too_large"
        
    except Exception as e:
        return False, f"type_validation_error_{str(e)}"
    
    # Check timestamp if present
    if "event_ts" in record:
        try:
            event_ts = record["event_ts"]
            if not isinstance(event_ts, (int, float)):
                return False, "invalid_event_ts_type"
            
            # Timestamp cannot be too far in future (more than 1 hour)
            current_ts = time.time() * 1000
            if event_ts > current_ts + 3600000:  # 1 hour in ms
                return False, "event_ts_too_future"
            
            # Timestamp cannot be too old (more than 1 day)
            if event_ts < current_ts - 86400000:  # 1 day in ms
                return False, "event_ts_too_old"
                
        except Exception as e:
            return False, f"timestamp_validation_error_{str(e)}"
    
    # Check coordinates if present
    if "lat" in record and "lon" in record:
        try:
            lat = record["lat"]
            lon = record["lon"]
            
            if not isinstance(lat, (int, float)) or not isinstance(lon, (int, float)):
                return False, "invalid_coordinate_type"
            
            # Coordinates must be in valid range
            if not (-90 <= lat <= 90) or not (-180 <= lon <= 180):
                return False, "coordinates_out_of_range"
            
            # Coordinates must be reasonable for Paris (rough bounds)
            if not (48.5 <= lat <= 49.0) or not (2.0 <= lon <= 2.8):
                return False, "coordinates_outside_paris"
                
        except Exception as e:
            return False, f"coordinate_validation_error_{str(e)}"
    
    return True, None

def log_validation_stats():
    """Log validation statistics every 15 seconds"""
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
            print("========================\n")
        
        metrics["last_stats_time"] = now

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

    print("🚀 Processor started (FAST MODE - 1 minute windows)")
    print("📊 Window size:", WINDOW_SIZE_SEC, "seconds (1 minute)")
    print("⏰ Grace period:", GRACE_SEC, "seconds (30 seconds)")
    print("🔄 Flush interval:", FLUSH_INTERVAL_SEC, "seconds")
    print("💡 Waiting for data...")

    try:
        while True:
            msg = c.poll(0.2)
            now_sec = int(time.time())

            if msg is not None:
                if msg.error():
                    # Skip errors but keep loop alive
                    # print("Consumer error:", msg.error())
                    pass
                else:
                    metrics["total_records"] += 1
                    print(f"📨 Received message #{metrics['total_records']}")
                    
                    try:
                        # Parse JSON
                        rec = json.loads(msg.value())
                        
                        # Validate record
                        is_valid, error_reason = validate_record(rec)
                        
                        if not is_valid:
                            metrics["invalid_records"] += 1
                            metrics["validation_errors"][error_reason] += 1
                            # Log validation error (can be commented out in production)
                            # print(f"Invalid record: {error_reason} - {rec}")
                            continue
                        
                        # Record is valid
                        metrics["valid_records"] += 1
                        
                        # Extract and process data
                        line = rec["line"]
                        veh = rec["vehicle_id"]
                        delay = int(rec["delay_sec"])
                        
                        # Prefer event_ts if present, else wall time
                        event_ts_ms = rec.get("event_ts")
                        evt_sec = int(event_ts_ms // 1000) if isinstance(event_ts_ms, (int, float)) else now_sec
                        win_start = floor_window(evt_sec)

                        key = (line, win_start)
                        st = windows[key]
                        st["vehicles"].add(veh)
                        st["sum_delay"] += delay
                        st["cnt"] += 1
                        if delay > st["max_delay"]:
                            st["max_delay"] = delay
                            
                    except json.JSONDecodeError as e:
                        # JSON parsing error
                        metrics["invalid_records"] += 1
                        metrics["validation_errors"]["json_parse_error"] += 1
                        # print(f"JSON parse error: {e}")
                    except Exception as e:
                        # Other processing errors
                        metrics["invalid_records"] += 1
                        metrics["validation_errors"]["processing_error"] += 1
                        # print(f"Processing error: {e}")

            # Periodic flush: emit windows that are complete (older than now - GRACE)
            if time.time() - last_flush >= FLUSH_INTERVAL_SEC:
                safe_before = now_sec - GRACE_SEC
                to_delete = []
                
                if windows:  # Only log when there are windows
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

    except KeyboardInterrupt:
        print("Shutting down...")
    finally:
        # Emit any remaining windows on shutdown
        for (line, win_start), st in list(windows.items()):
            emit_window(p, line, win_start, st)
            del windows[(line, win_start)]
        p.flush()
        c.close()
        
        # Print final stats
        print("\n=== Final Data Quality Stats ===")
        total = metrics["total_records"]
        valid = metrics["valid_records"]
        invalid = metrics["invalid_records"]
        
        if total > 0:
            valid_rate = (valid / total) * 100
            invalid_rate = (invalid / total) * 100
            
            print(f"Total records processed: {total}")
            print(f"Valid records: {valid} ({valid_rate:.1f}%)")
            print(f"Invalid records: {invalid} ({invalid_rate:.1f}%)")
            
            if metrics["validation_errors"]:
                print("\nValidation error breakdown:")
                sorted_errors = sorted(metrics["validation_errors"].items(), 
                                     key=lambda x: x[1], reverse=True)
                for error, count in sorted_errors:
                    print(f"  {error}: {count}")
        print("================================")

if __name__ == "__main__":
    main()
