# dirty_producer.py - Generate dirty data to test error handling capabilities
import time
import random
import orjson as json
from confluent_kafka import Producer
from typing import Dict, Any, Optional

BROKER = "localhost:19092"
TOPIC = "idfm.raw"

# Different types of dirty data
class DirtyDataTypes:
    MISSING_FIELDS = "missing_fields"
    INVALID_TYPES = "invalid_types"
    OUT_OF_RANGE = "out_of_range"
    MALFORMED_JSON = "malformed_json"
    DUPLICATE_RECORDS = "duplicate_records"
    FUTURE_TIMESTAMP = "future_timestamp"
    NEGATIVE_DELAY = "negative_delay"
    INVALID_COORDINATES = "invalid_coordinates"
    EMPTY_STRING = "empty_string"
    NULL_VALUES = "null_values"

def generate_clean_record() -> Dict[str, Any]:
    """Generate a clean standard record"""
    lines = ["M1", "M4", "T3a", "Bus38", "RERB"]
    return {
        "event_ts": int(time.time() * 1000),
        "line": random.choice(lines),
        "vehicle_id": f"veh-{random.randint(1, 200)}",
        "lat": 48.85 + random.random() / 100,
        "lon": 2.34 + random.random() / 100,
        "delay_sec": max(0, int(random.gauss(120, 90))),
    }

def generate_dirty_record(dirty_type: str) -> Optional[Dict[str, Any]]:
    """Generate different types of dirty data"""
    base_record = generate_clean_record()
    
    if dirty_type == DirtyDataTypes.MISSING_FIELDS:
        # Missing required fields
        fields_to_remove = random.sample(["line", "vehicle_id", "delay_sec"], random.randint(1, 2))
        for field in fields_to_remove:
            base_record.pop(field, None)
        return base_record
    
    elif dirty_type == DirtyDataTypes.INVALID_TYPES:
        # Wrong data types
        type_errors = {
            "event_ts": "invalid_timestamp",
            "line": 12345,
            "vehicle_id": None,
            "lat": "not_a_number",
            "lon": [1, 2, 3],
            "delay_sec": "very_late"
        }
        field_to_corrupt = random.choice(list(type_errors.keys()))
        base_record[field_to_corrupt] = type_errors[field_to_corrupt]
        return base_record
    
    elif dirty_type == DirtyDataTypes.OUT_OF_RANGE:
        # Values out of valid range
        range_errors = {
            "lat": random.choice([-200, 200, 999.99]),  # Lat outside [-90, 90]
            "lon": random.choice([-200, 200, 999.99]),  # Lon outside [-180, 180]
            "delay_sec": random.choice([-1000, 50000]),  # Delay too large or negative
            "event_ts": random.choice([0, -1, 9999999999999])  # Invalid timestamp
        }
        field_to_corrupt = random.choice(list(range_errors.keys()))
        base_record[field_to_corrupt] = range_errors[field_to_corrupt]
        return base_record
    
    elif dirty_type == DirtyDataTypes.MALFORMED_JSON:
        # Invalid JSON - will be handled at producer level
        return None  # Will create malformed JSON string
    
    elif dirty_type == DirtyDataTypes.DUPLICATE_RECORDS:
        # Duplicate records (same vehicle_id and timestamp)
        return base_record  # Will be duplicated at producer level
    
    elif dirty_type == DirtyDataTypes.FUTURE_TIMESTAMP:
        # Future timestamp
        base_record["event_ts"] = int((time.time() + random.randint(3600, 86400)) * 1000)
        return base_record
    
    elif dirty_type == DirtyDataTypes.NEGATIVE_DELAY:
        # Negative delay
        base_record["delay_sec"] = random.randint(-300, -1)
        return base_record
    
    elif dirty_type == DirtyDataTypes.INVALID_COORDINATES:
        # Invalid coordinates for Paris
        base_record["lat"] = random.choice([0, 90, -90, 180])
        base_record["lon"] = random.choice([0, 180, -180, 360])
        return base_record
    
    elif dirty_type == DirtyDataTypes.EMPTY_STRING:
        # Empty string
        string_fields = ["line", "vehicle_id"]
        field_to_empty = random.choice(string_fields)
        base_record[field_to_empty] = ""
        return base_record
    
    elif dirty_type == DirtyDataTypes.NULL_VALUES:
        # Null values
        base_record[random.choice(["line", "vehicle_id", "lat", "lon"])] = None
        return base_record
    
    return base_record

def create_malformed_json_string() -> str:
    """Create malformed JSON string"""
    malformed_examples = [
        '{"event_ts": 1234567890, "line": "M1", "vehicle_id": "veh-123", "lat": 48.85, "lon": 2.34, "delay_sec": 120,}',  # Trailing comma
        '{"event_ts": 1234567890, "line": "M1", "vehicle_id": "veh-123", "lat": 48.85, "lon": 2.34, "delay_sec": 120',  # Missing closing brace
        '{"event_ts": 1234567890, "line": "M1", "vehicle_id": "veh-123", "lat": 48.85, "lon": 2.34, "delay_sec": 120}',  # Valid but will be corrupted
        '{"event_ts": 1234567890, "line": "M1", "vehicle_id": "veh-123", "lat": 48.85, "lon": 2.34, "delay_sec": 120, "extra_field": }',  # Invalid value
    ]
    return random.choice(malformed_examples)

def main():
    producer = Producer({"bootstrap.servers": BROKER})
    
    # Dirty data ratio (30% dirty, 70% clean)
    DIRTY_RATIO = 0.3
    
    # Different types of dirty data and their ratios
    dirty_types = [
        DirtyDataTypes.MISSING_FIELDS,
        DirtyDataTypes.INVALID_TYPES,
        DirtyDataTypes.OUT_OF_RANGE,
        DirtyDataTypes.MALFORMED_JSON,
        DirtyDataTypes.DUPLICATE_RECORDS,
        DirtyDataTypes.FUTURE_TIMESTAMP,
        DirtyDataTypes.NEGATIVE_DELAY,
        DirtyDataTypes.INVALID_COORDINATES,
        DirtyDataTypes.EMPTY_STRING,
        DirtyDataTypes.NULL_VALUES,
    ]
    
    dirty_weights = [0.15, 0.15, 0.15, 0.1, 0.1, 0.1, 0.1, 0.05, 0.05, 0.05]  # Ratio for each type
    
    print("Dirty Data Producer started!")
    print(f"Dirty data ratio: {DIRTY_RATIO*100}%")
    print("Dirty data types:", dirty_types)
    
    record_count = 0
    dirty_count = 0
    
    try:
        while True:
            record_count += 1
            
            # Decide whether to generate clean or dirty data
            if random.random() < DIRTY_RATIO:
                dirty_count += 1
                dirty_type = random.choices(dirty_types, weights=dirty_weights)[0]
                
                if dirty_type == DirtyDataTypes.MALFORMED_JSON:
                    # Send malformed JSON string
                    malformed_json = create_malformed_json_string()
                    producer.produce(TOPIC, malformed_json)
                    print(f"[{record_count}] Sending MALFORMED JSON: {malformed_json[:50]}...")
                
                elif dirty_type == DirtyDataTypes.DUPLICATE_RECORDS:
                    # Send duplicate record
                    record = generate_clean_record()
                    json_str = json.dumps(record)
                    producer.produce(TOPIC, json_str)
                    producer.produce(TOPIC, json_str)  # Send second time
                    print(f"[{record_count}] Sending DUPLICATE record")
                
                else:
                    # Send other dirty record
                    dirty_record = generate_dirty_record(dirty_type)
                    if dirty_record:
                        json_str = json.dumps(dirty_record)
                        producer.produce(TOPIC, json_str)
                        print(f"[{record_count}] Sending DIRTY ({dirty_type}): {json_str[:100]}...")
            else:
                # Send clean data
                clean_record = generate_clean_record()
                json_str = json.dumps(clean_record)
                producer.produce(TOPIC, json_str)
                print(f"[{record_count}] Sending CLEAN record")
            
            producer.flush()
            
            # Print statistics every 10 records
            if record_count % 10 == 0:
                dirty_percentage = (dirty_count / record_count) * 100
                print(f"Stats: {record_count} total, {dirty_count} dirty ({dirty_percentage:.1f}%)")
            
            time.sleep(0.5)
            
    except KeyboardInterrupt:
        print(f"\nShutting down... Final stats: {record_count} total, {dirty_count} dirty")
    finally:
        producer.flush()

if __name__ == "__main__":
    main()
