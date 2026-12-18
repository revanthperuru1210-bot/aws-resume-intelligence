# TalentPulse AI — AWS Resume Screening & Recruiter Intelligence Platform

A complete, beginner-friendly **Python Flask + Boto3** web application for automated resume upload, skill extraction, ATS scoring, centralized candidate history, real-time **Amazon SNS** alerts, and an intelligent recruiter chatbot — backed by **Amazon DynamoDB**, secured with **AWS IAM**, and ready for **Amazon EC2** deployment.

## Features
- **Recruiter Dashboard (`/`)**: Live KPIs, hiring pipeline breakdown, top detected skills, and AWS service health monitor.
- **Resume Upload & Parser (`/upload`)**: Drag-and-drop `.pdf`, `.docx`, `.txt`, `.md` upload or paste text; extracts contact info, experience, education, skills, ATS match score, strengths/gaps, SHA-256 hash, and triggers SNS alerts.
- **Centralized Candidate History (`/candidates`)**: Searchable/filterable pipeline (`New`, `Shortlisted`, `Interview`, `Hired`, `Rejected`) with full chronological audit timeline and recruiter notes.
- **Recruiter AI Chatbot (`/chatbot`)**: Natural-language candidate queries (*"Who knows Python and AWS?"*, *"Pipeline summary"*, *"Top 3 candidates"*).
- **AWS & DynamoDB Diagnostics (`/aws-setup`)**: Live Boto3 verification of IAM identity, all 4 DynamoDB tables, SNS test alerts, and EC2 IMDSv2 status.

## Quick Start

```bash
pip install -r requirements.txt
python app.py
```

Visit `http://localhost:5000`.

For full architecture diagrams, DynamoDB table schemas, manual AWS Console creation steps, IAM policy JSON, SNS setup, and EC2 deployment instructions, read [DOCUMENTATION.md](./DOCUMENTATION.md).
