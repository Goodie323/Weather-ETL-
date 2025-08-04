# ETL Weather Data Pipeline

## Overview
Containerized Apache Airflow pipeline that extracts weather data, transforms it, and loads it into a PostgreSQL database. Designed for easy local development and production deployment. Includes database access via DBeaver for exploration and debugging.

## Features
- Scheduled weather data ingestion using Airflow DAGs
- PostgreSQL backend for persistence
- Fully Dockerized for consistency
- Easy inspection with DBeaver
- CI/CD-ready (GitHub Actions) for automated validation and build


## Prerequisites
- Docker & Docker Compose
- Git
- (Optional) DBeaver for DB inspection

## Setup (local)

1. Copy and populate environment variables:
   ```bash
   cp .env.example .env
   # edit .env with POSTGRES_USER, POSTGRES_PASSWORD, POSTGRES_DB

   ```

