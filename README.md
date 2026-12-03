# Distributed Real-Time Log Analytics System

## Overview

A Python-based distributed log analytics system that collects, processes, and analyzes application events in real time using Apache Kafka.

The project simulates an online shopping application and processes events such as:

* User login
* Product searches
* User registration
* Order creation
* Successful and failed payments
* Application errors

## Architecture

1. **Event Producer:** Generates application events.
2. **Apache Kafka:** Receives and distributes events through topics and partitions.
3. **Processing Workers:** Consume, validate, enrich, and process events in parallel.
4. **Aggregator:** Collects processed events.
5. **PostgreSQL:** Stores analytics data.
6. **Streamlit Dashboard:** Displays real-time analytics and system statistics.

## Technologies

* Python 3.12
* Apache Kafka 4.3.1
* Docker Desktop
* PostgreSQL
* Streamlit
* Git and GitHub

## Development and Deployment Architecture

Development and initial testing are performed on one Windows laptop.

The planned deployment uses multiple physical computers connected through the same local network:

* Main computer: Kafka, PostgreSQL, aggregator, dashboard, and management.
* Worker computers: Kafka-connected processing workers.

The goal is to demonstrate distributed event processing across separate machines, not just multiple local processes.

## Reliability and Processing

* Kafka topics use partitions for parallel consumption.
* Workers use consumer groups.
* Invalid events are routed to a separate failed-events topic.
* Input offsets are committed after output messages are acknowledged.
* Processing follows an at-least-once delivery approach.

## Project Status

\[x] Stage 1: Environment and project setup

\[x] Stage 2: Kafka broker, topics, and connectivity tests

\[x] Stage 3: Event schema and real-time event producer

\[x] Stage 4: Processing workers, event validation, and failure handling

\[x] Stage 5A: Multiple local workers and Kafka partition assignment

\[ ] Stage 5B: Multi-machine worker deployment

\[x] Stage 6: Aggregator, live statistics, and JSONL sink

\[ ] Stage 7: Real-time analytics dashboard

\[ ] Stage 8: Performance evaluation and documentation

