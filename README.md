# DEAI Data Ingestion Pipeline (SQL + NoSQL)

## Overview
This project implements an end-to-end **Data Engineering + AI (DEAI)** ingestion pipeline.
It ingests large-scale e-commerce data into **MySQL (relational)** and **MongoDB (NoSQL)** systems
using secure, batch-oriented, and production-ready practices.

---

## Architecture
CSV Data  
→ Python Ingestion Pipeline  
→ MySQL (Transactional Orders)  
→ MongoDB (Seller Metadata)  
→ AI/ML (Next Phase)

---

## Technologies Used
- Python
- Pandas
- MySQL
- MongoDB
- Environment Variables
- Batch Processing
- Logging

---

## Security
All database credentials are managed using **environment variables**.
Secrets are excluded from version control using `.gitignore`.

---

## How to Run

### 1. Create virtual environment (optional)
```bash
python -m venv venv
source venv/bin/activate
