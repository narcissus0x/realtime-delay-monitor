# Real-time Transport Analytics với Data Quality Validation

## Tổng quan

Dự án này mô phỏng hệ thống phân tích giao thông real-time cho IDFM/RATP với khả năng xử lý và lọc data bẩn. Hệ thống bao gồm:

- **Data Producer**: Tạo dữ liệu giả (sạch và bẩn)
- **Stream Processor**: Xử lý và validate dữ liệu real-time
- **Dashboard**: Hiển thị KPI và metrics data quality

## Kiến trúc

```
Dirty Producer → Kafka (idfm.raw) → KPI Processor → Kafka (idfm.kpi) → Dashboard
     ↓              ↓                    ↓              ↓
  Data bẩn    Raw messages      Validated data    Clean KPI
```

## Các loại Data Bẩn

### 1. **Missing Fields** (15%)
- Thiếu các field bắt buộc: `line`, `vehicle_id`, `delay_sec`
- Ví dụ: `{"event_ts": 1234567890, "lat": 48.85}` (thiếu line, vehicle_id)

### 2. **Invalid Types** (15%)
- Kiểu dữ liệu sai: string thay vì số, null values
- Ví dụ: `{"line": 12345, "delay_sec": "very_late"}`

### 3. **Out of Range** (15%)
- Giá trị nằm ngoài phạm vi hợp lệ
- Ví dụ: `{"lat": 200, "delay_sec": 50000}`

### 4. **Malformed JSON** (10%)
- JSON syntax không hợp lệ
- Ví dụ: `{"event_ts": 1234567890, "line": "M1",}` (trailing comma)

### 5. **Duplicate Records** (10%)
- Records trùng lặp hoàn toàn

### 6. **Future Timestamp** (10%)
- Timestamp trong tương lai quá xa (>1 giờ)

### 7. **Negative Delay** (10%)
- Delay âm quá nhiều (<-60 giây)

### 8. **Invalid Coordinates** (5%)
- Tọa độ ngoài phạm vi Paris hoặc không hợp lệ

### 9. **Empty String** (5%)
- String fields rỗng

### 10. **Null Values** (5%)
- Giá trị null trong các field quan trọng

## Validation Rules

### Required Fields
- `line`: String không rỗng
- `vehicle_id`: String không rỗng  
- `delay_sec`: Số nguyên/float

### Data Type Validation
- `event_ts`: Số nguyên/float (milliseconds)
- `lat/lon`: Số nguyên/float

### Range Validation
- `delay_sec`: -60 ≤ delay ≤ 86400 (1 ngày)
- `event_ts`: Không quá cũ (>1 ngày) hoặc quá mới (>1 giờ)
- `lat`: 48.5 ≤ lat ≤ 49.0 (Paris bounds)
- `lon`: 2.0 ≤ lon ≤ 2.8 (Paris bounds)

## Cách chạy

### 1. Start Infrastructure
```powershell
cd C:\Users\douyk\Desktop\Dataa
docker compose up -d
```

### 2. Install Dependencies
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 3. Chạy Dirty Data Producer
```powershell
python dirty_producer.py
```

### 4. Chạy KPI Processor (với validation)
```powershell
python processor_kpi.py
```

### 5. Start Dashboard
```powershell
streamlit run dashboard.py
```

## Monitoring

### Console UI
- Truy cập `http://localhost:8080` để xem topics và messages
- Monitor `idfm.raw` để thấy data bẩn
- Monitor `idfm.kpi` để thấy data đã được lọc

### Processor Logs
Processor sẽ log thống kê data quality mỗi 30 giây:

```
=== Data Quality Stats ===
Total records: 1000
Valid records: 700 (70.0%)
Invalid records: 300 (30.0%)
Top validation errors:
  missing_field_line: 45
  invalid_delay_type: 38
  coordinates_out_of_range: 32
  delay_too_negative: 28
  invalid_line_type_or_empty: 25
========================
```

### Dashboard Metrics
Dashboard hiển thị:
- Số lượng KPI windows
- Số tuyến đường unique
- Timestamp của record mới nhất
- Bar chart độ trễ theo tuyến
- Bảng KPI chi tiết

## Data Quality Metrics

Hệ thống track các metrics sau:

- **Total Records**: Tổng số records nhận được
- **Valid Records**: Số records hợp lệ được xử lý
- **Invalid Records**: Số records bị reject
- **Validation Errors**: Breakdown theo loại lỗi

## Cấu hình

### Dirty Data Ratio
Trong `dirty_producer.py`, có thể điều chỉnh tỷ lệ data bẩn:
```python
DIRTY_RATIO = 0.3  # 30% dirty, 70% clean
```

### Validation Strictness
Trong `processor_kpi.py`, có thể điều chỉnh các rules validation:
```python
# Cho phép delay âm nhẹ
if delay_sec < -60:  # Có thể thay đổi thành -30
    return False, "delay_too_negative"
```

## Production Considerations

1. **Logging**: Uncomment các dòng print để debug
2. **Metrics**: Có thể export metrics ra Prometheus/Grafana
3. **Alerting**: Thêm alert khi tỷ lệ data bẩn quá cao
4. **Dead Letter Queue**: Gửi data bẩn vào topic riêng để phân tích
5. **Schema Registry**: Sử dụng Avro/Protobuf thay vì JSON

## File Structure

```
├── docker-compose.yml          # Kafka infrastructure
├── console-config.yml          # Console configuration
├── mock_producer.py            # Clean data producer (original)
├── dirty_producer.py           # Dirty data producer (new)
├── processor_kpi.py            # KPI processor with validation (enhanced)
├── dashboard.py                # Streamlit dashboard
├── requirements.txt            # Python dependencies
└── README.md                   # This file
```

## Testing Data Quality

Để test khả năng xử lý data bẩn:

1. Chạy `dirty_producer.py` với tỷ lệ bẩn cao (0.8)
2. Monitor logs của `processor_kpi.py`
3. Kiểm tra dashboard vẫn hiển thị KPI hợp lệ
4. Verify không có data bẩn leak vào KPI output

Hệ thống này giúp hiểu cách xử lý data quality trong streaming applications thực tế!
