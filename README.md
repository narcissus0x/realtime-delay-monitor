# Real-time Transport Analytics System - Project Overview

## 🎯 Project Description

This project implements a **real-time transport analytics system** that processes IDFM (Île-de-France Mobilités) transport data to calculate KPIs (Key Performance Indicators) and display them on a live dashboard. The system demonstrates modern data engineering practices including stream processing, data validation, and real-time visualization.

## 🏗️ System Architecture

### High-Level Architecture
```
Data Sources → Kafka → Stream Processor → KPI Calculator → Dashboard
     ↓              ↓           ↓              ↓           ↓
Mock Producer → Raw Topic → Validation → Aggregation → Streamlit UI
```



### Technology Stack
- **Message Queue**: Apache Kafka (Redpanda)
- **Stream Processing**: Python + Confluent Kafka
- **Data Validation**: Custom validation logic
- **Visualization**: Streamlit
- **Containerization**: Docker Compose
- **Data Format**: JSON

## 📁 File Structure

```
project/
├── docker-compose.yml          # Kafka infrastructure setup
├── console-config.yml          # Redpanda Console configuration
├── requirements.txt            # Python dependencies
├── mock_producer.py            # Clean data generator
├── dirty_producer.py           # Dirty data generator for testing
├── processor_kpi.py            # Stream processor with validation
├── dashboard.py                # Streamlit dashboard
├── demo_data_quality.py        # Automated demo script
└── README.md                   # Project documentation
```

## 🔄 Data Flow

### 1. Data Generation
- **Mock Producer**: Generates clean, realistic IDFM transport data
- **Dirty Producer**: Generates various types of invalid data for testing

### 2. Data Ingestion
- Data is published to Kafka topic `idfm.raw`
- Each message contains transport event information

### 3. Stream Processing
- **Consumer**: Reads from `idfm.raw` topic
- **Validation**: Filters out invalid/dirty data
- **Aggregation**: Calculates KPIs in 1-minute windows
- **Producer**: Publishes KPIs to `idfm.kpi` topic

### 4. Visualization
- **Dashboard**: Consumes KPI data and displays real-time analytics
- **Charts**: Bar charts, tables, performance rankings
- **Alerts**: Critical alerts for delays and service disruptions

## 🛠️ Component Functions

### Mock Producer (`mock_producer.py`)
- Generates realistic IDFM transport data
- Simulates vehicle delays, locations, and timestamps
- Publishes to `idfm.raw` topic

### Dirty Producer (`dirty_producer.py`)
- Generates various types of invalid data:
  - Missing fields
  - Invalid data types
  - Out-of-range values
  - Malformed JSON
  - Future timestamps
  - Invalid coordinates
- Tests data validation capabilities

### KPI Processor (`processor_kpi.py`)
- **Consumer**: Reads raw data from `idfm.raw`
- **Validator**: Filters invalid data with comprehensive rules
- **Aggregator**: Calculates KPIs in tumbling windows:
  - Average delay per line
  - Maximum delay per line
  - Number of active vehicles per line
- **Producer**: Publishes KPIs to `idfm.kpi`
- **Metrics**: Tracks data quality statistics

### Dashboard (`dashboard.py`)
- **Consumer**: Reads KPI data from `idfm.kpi`
- **Visualization**: Displays real-time charts and tables
- **Analysis**: Performance rankings and alerts
- **Auto-refresh**: Updates every 2 seconds

### Demo Script (`demo_data_quality.py`)
- **Orchestration**: Starts all components automatically
- **Monitoring**: Monitors process health
- **Cleanup**: Graceful shutdown of all services

## ⏱️ Timeline and Processing

### Window Processing
- **Window Size**: 1 minute (configurable)
- **Grace Period**: 30 seconds
- **Flush Interval**: 1 second
- **Total Wait Time**: ~1.5 minutes for first KPI

### Data Quality Metrics
- **Validation Rate**: Tracked every 15 seconds
- **Error Types**: Categorized by validation failure
- **Success Rate**: Percentage of valid records

## 🎯 Use Cases

### 1. Real-time Monitoring
- Monitor transport delays across all lines
- Identify service disruptions immediately
- Track performance trends

### 2. Data Quality Assurance
- Validate incoming data streams
- Filter out invalid records
- Maintain data integrity

### 3. Performance Analysis
- Compare performance across lines
- Identify problem areas
- Generate alerts for critical issues

### 4. System Testing
- Test with clean and dirty data
- Validate error handling
- Demonstrate data quality processes

## 📈 Scalability Considerations

### Horizontal Scaling
- **Kafka Partitions**: Can be increased for higher throughput
- **Consumer Groups**: Multiple processors can run in parallel
- **Load Balancing**: Distribute processing across multiple instances

### Performance Optimization
- **Batch Processing**: Process multiple messages together
- **Caching**: Cache frequently accessed data
- **Compression**: Compress messages for better throughput

### Monitoring and Alerting
- **Health Checks**: Monitor component health
- **Metrics Collection**: Track system performance
- **Alerting**: Notify on critical issues

## 🔧 Configuration

### Environment Variables
- `BROKER`: Kafka broker address (default: localhost:19092)
- `RAW_TOPIC`: Raw data topic (default: idfm.raw)
- `KPI_TOPIC`: KPI data topic (default: idfm.kpi)

### Docker Configuration
- **Redpanda**: Kafka-compatible message broker
- **Console**: Web UI for Kafka management
- **Ports**: 19092 (Kafka), 8080 (Console), 8501 (Dashboard)

## 🚀 Getting Started

### Prerequisites
- Docker Desktop
- Python 3.8+
- Virtual environment (recommended)

### Quick Start
1. **Clone Repository**: Download project files
2. **Install Dependencies**: `pip install -r requirements.txt`
3. **Start Demo**: `python demo_data_quality.py`
4. **Access Dashboard**: http://localhost:8501
5. **Monitor Kafka**: http://localhost:8080

### Manual Start
1. **Start Infrastructure**: `docker compose up -d`
2. **Start Producer**: `python dirty_producer.py`
3. **Start Processor**: `python processor_kpi.py`
4. **Start Dashboard**: `streamlit run dashboard.py`

## 📊 Expected Output

### Dashboard Features
- **Real-time Charts**: Delay trends by line
- **Performance Tables**: Latest KPI data
- **Rankings**: Best and worst performing lines
- **Alerts**: Critical service issues
- **Summary**: Overall system health


### Data Quality Stats
- **Total Records**: Number of messages processed
- **Valid Records**: Successfully processed messages
- **Invalid Records**: Filtered out messages
- **Error Breakdown**: Types of validation failures

## 🔍 Troubleshooting

### Common Issues
- **No Data**: Check if producer is running
- **Empty KPIs**: Wait for window completion (~1.5 minutes)
- **Connection Errors**: Verify Docker is running
- **Port Conflicts**: Check if ports are available

### Debugging
- **Processor Logs**: Check validation statistics
- **Kafka Console**: Monitor topic activity
- **Dashboard Logs**: Check for consumption errors

## 📚 Learning Outcomes

This project demonstrates:
- **Stream Processing**: Real-time data processing
- **Data Validation**: Quality assurance techniques
- **Kafka Integration**: Message queue usage
- **Real-time Visualization**: Live dashboard creation
- **System Architecture**: Microservices design
- **Error Handling**: Robust error management
- **Monitoring**: System health tracking

## 🎓 Educational Value

Perfect for learning:
- **Data Engineering**: ETL/ELT processes
- **Stream Processing**: Real-time analytics
- **Data Quality**: Validation and cleansing
- **System Design**: Scalable architecture
- **DevOps**: Containerization and orchestration
- **Monitoring**: Observability and alerting



### Result
![System Architecture](image.png)


![Dashboard Interface](image2.png)

![Dashboard Interface](image3.png)

