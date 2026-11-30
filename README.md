# Distributed Real-Time Log Analytics System

## Overview
A Python-based distributed log analytics system that collects, processes, and analyzes application events in real time using Apache Kafka.

The project simulates an online shopping application and processes events such as:
- User login
- Product searches
- Order creation
- Successful and failed payments
- Application errors

## Architecture

1. **Event Producer:** Generates application events.
2. **Apache Kafka:** Receives and distributes events through topics and partitions.
3. **Processing Workers:** Consume and process events in parallel.
4. **Aggregator:** Collects processed events.
5. **PostgreSQL:** Stores analytics data.
6. **Streamlit Dashboard:** Displays real-time analytics and system statistics.

## Technologies
- Python 3.12
- Apache Kafka
- Docker Desktop
- PostgreSQL
- Streamlit
- Git and GitHub

## Development Environment
The initial version runs on one Windows laptop using multiple worker processes.

The architecture will later support workers running on separate computers connected through the same local network.

## Project Status
Stage 2: Kafka broker, topics, and connectivity test.

