# AC52048 - Assessment 2: IIS ETL Pipeline

**Student:** Mahmued Alardawi - 2708510  
**Module:** AC52048 - Data Engineering  
**University:** University of Dundee

An automated ETL pipeline built with Apache Airflow and Docker that processes Microsoft IIS web server log files into a PostgreSQL star schema data warehouse. Includes dimension and fact table loading, IP geolocation, browser and OS parsing, and live Power BI reporting via DirectQuery.

---

## Project Files

| File | Description |
|------|-------------|
| `docker-compose.yaml` | Docker setup for Airflow and PostgreSQL |
| `Dockerfile` | Custom Airflow image with required packages |
| `dags/etl/etl_pipeline.py` | Main Airflow DAG |
| `dags/etl/parser.py` | IIS log file parser |
| `dags/etl/dim_loader.py` | Dimension table loaders |
| `dags/etl/fact_loader.py` | Fact table loader |
| `dags/helpers/utils.py` | Utility functions (IP lookup, browser/OS parsing) |

The full project report (PDF) and Power BI dashboard (.pbix) are included in the repository.

---

## Power BI Report

The Power BI report can be accessed online here:

[Open Power BI Report](https://dmail-my.sharepoint.com/:u:/r/personal/2708510_dundee_ac_uk/Documents/Desktop/AC52048%20-%20Data%20Engineering/Assessment%202%20-%20ETL/2708510_Assessment%202_BI%20Report.pbix?csf=1&web=1&e=EevS9U)

Or open the `.pbix` file locally using Power BI Desktop.

---

## Requirements

- Windows 10/11
- Docker Desktop installed
- WSL 2 enabled
- Minimum 8GB RAM
- Power BI Desktop (for the dashboard)

---

## Setup Instructions

### 1. Clone the Repository

```bash
git clone https://github.com/MahmuedAlardawi/AC52048-Assessment-2-ETL.git
cd AC52048-Assessment-2-ETL
```

### 2. Create the Environment File

Create a `.env` file in the root folder:

```
AIRFLOW_UID=50000
```

### 3. Add Your IIS Log Files

Place your `.log` files inside the `iis_data/` folder:

```
airflow-docker/
└── iis_data/
    ├── u_ex091024.log
    ├── u_ex091025.log
    └── ...
```

### 4. Build and Start Docker

```bash
docker compose build
docker compose up
```

This will start all containers including Airflow, the warehouse PostgreSQL database, and Redis.

### 5. Access Airflow

Open your browser and go to:

```
http://localhost:8080
```

Login with:
- **Username:** airflow
- **Password:** airflow

### 6. Connect Airflow to the Warehouse

Go to **Admin > Connections > Add Connection** and fill in:

| Field | Value |
|-------|-------|
| Conn Id | warehouse_pg |
| Connection Type | Postgres |
| Host | warehouse_postgres |
| Schema | iis_warehouse |
| Login | warehouse_user |
| Password | warehouse_pass |
| Port | 5432 |

### 7. Add the IP2Location API Key

Go to **Admin > Variables > Add** and fill in:

| Key | Value |
|-----|-------|
| IP2LOCATION_API_KEY | your_api_key_here |

You can get a free API key from [https://www.ip2location.io/](https://www.ip2location.io/)

### 8. Create the Star Schema

Open pgAdmin and connect to the warehouse:

| Field | Value |
|-------|-------|
| Host | localhost |
| Port | 5433 |
| Database | iis_warehouse |
| User | warehouse_user |
| Password | warehouse_pass |

Run the SQL script to create all dimension and fact tables.

### 9. Trigger the Pipeline

In the Airflow UI, find the `iis_etl` DAG and trigger it manually, or wait for it to run automatically every 30 minutes.

### 10. Connect Power BI

Open Power BI Desktop and connect using:

| Field | Value |
|-------|-------|
| Server | localhost:5433 |
| Database | iis_warehouse |
| Mode | DirectQuery |

---

## Stopping the Project

```bash
docker compose down
```

To reset everything including all data:

```bash
docker compose down -v
```

> Note: Running `down -v` will delete the Airflow database including your saved connection and API key variable. You will need to re-add them.

---

## Use of AI

Throughout this project, Claude by Anthropic was used as an AI assistant to help with writing and debugging code, troubleshooting configuration issues, and improving various pipeline functions. All code was reviewed and tested manually, and all design decisions were made by the student.