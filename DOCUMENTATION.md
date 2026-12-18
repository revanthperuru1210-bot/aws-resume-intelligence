# TalentPulse AI — Complete Project Documentation

**AWS Serverless Resume Screening, Candidate History & Recruiter Intelligence Platform**

---

## 1. Project Overview & Problem Statement

Recruiters frequently receive hundreds or thousands of resumes per requisition. Manual screening is slow, inconsistent, and error-prone, while traditional tools often lack real-time processing, tamper-evident document verification, centralized candidate audit history, and conversational insights.

**TalentPulse AI** solves this with a modern, responsive web platform powered by **Python Flask** and **AWS Boto3**, integrating **Amazon DynamoDB**, **Amazon SNS**, **AWS IAM**, and **Amazon EC2**:

- **Automated Resume Upload & Parsing**: Accepts `.pdf`, `.docx`, `.txt`, and `.md` files (or pasted text), generates a SHA-256 integrity hash, extracts contact details, education, years of experience, and 50+ normalized technical skills.
- **Real-Time ATS Match Scoring**: Evaluates each candidate against target job requisitions (`ResumeIQ_JobRoles`) using weighted required skills (60%), preferred skills (20%), and experience (20%), highlighting strengths and skill gaps.
- **Centralized Candidate History**: Records every upload, parsing event, status change, recruiter note, and SNS notification in an immutable timeline (`ResumeIQ_CandidateHistory`).
- **Real-Time Recruiter Alerts (Amazon SNS)**: Automatically publishes notifications when a high-scoring candidate is screened (default `>= 75%`) or when a candidate advances to `Shortlisted`, `Interview`, or `Hired`.
- **Intelligent Recruiter Chatbot**: Answers natural-language queries (e.g., *"Who knows Python and AWS?"*, *"Pipeline summary"*, *"Top 3 candidates"*) against live candidate records and stores conversation logs (`ResumeIQ_ChatLogs`).
- **Zero-Friction Local Sandbox Mode**: Automatically falls back to a pre-seeded `local_data.json` store when AWS credentials or DynamoDB tables are not yet provisioned, switching seamlessly to live AWS DynamoDB once configured.

---

## 2. System Architecture

```mermaid
flowchart LR
    U["Recruiter Browser (HTML/CSS/JS)"] -->|HTTP/JSON| EC2["Amazon EC2 / Flask + Gunicorn (app.py)"]
    EC2 -->|Boto3 STS/IAM| IAM["AWS IAM (Least-Privilege Role / Identity)"]
    EC2 -->|Boto3 Put/Get/Query/Scan| DDB1[("DynamoDB: ResumeIQ_Candidates")]
    EC2 -->|Boto3 Put/Query| DDB2[("DynamoDB: ResumeIQ_CandidateHistory")]
    EC2 -->|Boto3 Put/Get/Scan| DDB3[("DynamoDB: ResumeIQ_JobRoles")]
    EC2 -->|Boto3 Put/Query| DDB4[("DynamoDB: ResumeIQ_ChatLogs")]
    EC2 -->|Boto3 Publish| SNS["Amazon SNS Topic (Recruiter Alerts)"]
    SNS -->|Email / SMS| R["Recruiter Inbox"]
```

---

## 3. Folder Structure

The project follows a strict, beginner-friendly structure with **no `static/` folder** and **all Python backend code inside `app.py`**:

```text
aws-resume-intelligence/
├── app.py                  # Complete Flask backend, Boto3 AWS clients, parser & chatbot
├── requirements.txt        # Python dependencies (Flask, boto3, pypdf, python-docx, gunicorn)
├── .env.example            # Environment configuration template
├── README.md               # Quick-start guide
├── DOCUMENTATION.md        # Complete architecture, AWS Console & deployment manual
└── templates/              # All HTML, embedded CSS, and embedded JavaScript
    ├── base.html           # Shared responsive layout, navigation, theme CSS & JS helpers
    ├── index.html          # Recruiter Dashboard (KPIs, pipeline/skills charts, AWS status)
    ├── upload.html         # Resume Upload & Real-Time Parsing Studio + Job Role creator
    ├── candidates.html     # Searchable Candidate Pipeline & Centralized Audit History modal
    ├── chatbot.html        # Intelligent Recruiter Chatbot interface
    └── aws_setup.html      # Live Boto3 diagnostics (IAM, DynamoDB, SNS, EC2) & Console guide
```

---

## 4. Amazon DynamoDB Database Design

This project uses **4 purpose-built DynamoDB tables** designed specifically for automated resume screening, centralized candidate audit history, job benchmarks, and recruiter chatbot logs.

### Table Summary

| # | Table Name | Partition Key (PK) | Sort Key (SK) | Capacity Mode | Purpose |
|---|---|---|---|---|---|
| 1 | `ResumeIQ_Candidates` | `candidate_id` (`String`) | *None* | On-demand | Stores parsed candidate profiles, skills, ATS match score, file SHA-256 hash, and current pipeline status. |
| 2 | `ResumeIQ_CandidateHistory` | `candidate_id` (`String`) | `event_timestamp` (`String`) | On-demand | Stores chronological audit trail events (`UPLOADED`, `PARSED`, `STATUS_CHANGED`, `NOTE_ADDED`, `SNS_ALERT_SENT`). |
| 3 | `ResumeIQ_JobRoles` | `job_id` (`String`) | *None* | On-demand | Stores open job requisitions, required/preferred skills, minimum experience, and SNS alert thresholds. |
| 4 | `ResumeIQ_ChatLogs` | `session_id` (`String`) | `message_timestamp` (`String`) | On-demand | Stores recruiter chatbot queries, AI responses, and matched candidate IDs per session. |

### Table Attribute Schemas

1. **`ResumeIQ_Candidates`**
   - `candidate_id` (PK, String) — e.g., `cand_8f3a12bc`
   - `full_name` (String), `email` (String), `phone` (String)
   - `target_role_id` (String), `target_role` (String)
   - `skills` (List of Strings), `experience_years` (Number), `education` (String)
   - `match_score` (Number, 0–100), `status` (`New` | `Shortlisted` | `Interview` | `Hired` | `Rejected`)
   - `filename` (String), `file_hash` (String), `resume_summary` (String)
   - `strengths` (List), `gaps` (List), `raw_excerpt` (String)
   - `created_at` (String), `updated_at` (String)

2. **`ResumeIQ_CandidateHistory`**
   - `candidate_id` (PK, String)
   - `event_timestamp` (SK, String) — `<ISO-8601>#<event_id>` for guaranteed chronological uniqueness
   - `event_id` (String), `event_type` (String), `actor` (String), `details` (String)
   - `previous_status` (String), `new_status` (String)

3. **`ResumeIQ_JobRoles`**
   - `job_id` (PK, String) — e.g., `job_cloud_backend`
   - `title` (String), `department` (String)
   - `required_skills` (List), `preferred_skills` (List)
   - `min_experience` (Number), `min_score_alert` (Number), `is_active` (Boolean), `created_at` (String)

4. **`ResumeIQ_ChatLogs`**
   - `session_id` (PK, String) — e.g., `sess_recruiter_web`
   - `message_timestamp` (SK, String) — `<ISO-8601>#<msg_id>`
   - `sender` (String), `query_text` (String), `response_text` (String), `matched_candidate_ids` (List)

### How to Create the Tables Manually in AWS Console

Follow these exact steps in the **AWS Management Console**:

1. Sign in to the **AWS Console** and select your target region (for example, **US East (N. Virginia) `us-east-1`**) in the top-right corner.
2. Search for **DynamoDB** in the top search bar and open the DynamoDB service.
3. In the left navigation menu, click **Tables**, then click the orange **Create table** button.
4. Create **Table 1 (`ResumeIQ_Candidates`)**:
   - **Table name**: `ResumeIQ_Candidates`
   - **Partition key**: `candidate_id` | Type: **String**
   - **Sort key**: Leave empty
   - **Table settings**: Choose **Customize settings** → **Capacity mode: On-demand** (recommended so you only pay per request with zero idle cost).
   - **Encryption at rest**: Keep **Owned by Amazon DynamoDB** (secure AES-256 encryption).
   - Click **Create table**.
5. Repeat Step 3–4 for **Table 2 (`ResumeIQ_CandidateHistory`)**:
   - **Table name**: `ResumeIQ_CandidateHistory`
   - **Partition key**: `candidate_id` | Type: **String**
   - **Sort key**: `event_timestamp` | Type: **String**
   - **Capacity mode**: **On-demand** → Click **Create table**.
6. Repeat Step 3–4 for **Table 3 (`ResumeIQ_JobRoles`)**:
   - **Table name**: `ResumeIQ_JobRoles`
   - **Partition key**: `job_id` | Type: **String**
   - **Sort key**: Leave empty
   - **Capacity mode**: **On-demand** → Click **Create table**.
7. Repeat Step 3–4 for **Table 4 (`ResumeIQ_ChatLogs`)**:
   - **Table name**: `ResumeIQ_ChatLogs`
   - **Partition key**: `session_id` | Type: **String**
   - **Sort key**: `message_timestamp` | Type: **String**
   - **Capacity mode**: **On-demand** → Click **Create table**.
8. Wait ~15–30 seconds until all 4 tables show Status **Active**.

### How `app.py` Connects to DynamoDB via Boto3

In `app.py`, `AWSPlatformManager` initializes a Boto3 session and binds all 4 tables:

```python
self.session = boto3.session.Session(region_name=self.region)
self.dynamodb_resource = self.session.resource("dynamodb")
self.candidates_table = self.dynamodb_resource.Table(CANDIDATES_TABLE_NAME)
self.history_table = self.dynamodb_resource.Table(HISTORY_TABLE_NAME)
self.jobs_table = self.dynamodb_resource.Table(JOBS_TABLE_NAME)
self.chat_table = self.dynamodb_resource.Table(CHAT_TABLE_NAME)
```

All Python `float` values are safely converted to `Decimal` via `to_dynamodb_safe()` before writing and converted back via `from_dynamodb_safe()` before returning JSON responses.

---

## 5. AWS IAM, Amazon SNS & Amazon EC2 Setup

### A. AWS IAM Configuration (Least Privilege)

Never embed root account credentials in your application. Create a dedicated IAM Policy named `TalentPulseAI-Policy`:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "DynamoDBResumeIQAccess",
      "Effect": "Allow",
      "Action": [
        "dynamodb:PutItem",
        "dynamodb:GetItem",
        "dynamodb:UpdateItem",
        "dynamodb:DeleteItem",
        "dynamodb:Scan",
        "dynamodb:Query",
        "dynamodb:DescribeTable"
      ],
      "Resource": [
        "arn:aws:dynamodb:*:*:table/ResumeIQ_Candidates",
        "arn:aws:dynamodb:*:*:table/ResumeIQ_CandidateHistory",
        "arn:aws:dynamodb:*:*:table/ResumeIQ_JobRoles",
        "arn:aws:dynamodb:*:*:table/ResumeIQ_ChatLogs"
      ]
    },
    {
      "Sid": "SNSPublishAccess",
      "Effect": "Allow",
      "Action": [
        "sns:Publish",
        "sns:GetTopicAttributes"
      ],
      "Resource": "arn:aws:sns:*:*:ResumeIQ-Recruiter-Alerts"
    },
    {
      "Sid": "IdentityVerification",
      "Effect": "Allow",
      "Action": ["sts:GetCallerIdentity"],
      "Resource": "*"
    }
  ]
}
```

- **For Amazon EC2 (Recommended)**: Create an **IAM Role** for EC2 (`TalentPulseAI-EC2-Role`), attach `TalentPulseAI-Policy`, and attach that role to your EC2 instance. Boto3 will automatically use temporary IAM Role credentials via IMDSv2 with zero hardcoded keys.
- **For Local Testing**: Create an IAM User with `TalentPulseAI-Policy`, generate an Access Key, and set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` in `.env` (or run `aws configure`).

### B. Amazon SNS Setup (Real-Time Recruiter Alerts)

1. Open **AWS Console → Amazon SNS → Topics → Create topic**.
2. Select **Standard** type and set Name to `ResumeIQ-Recruiter-Alerts`.
3. Click **Create topic** and copy the **ARN** (e.g., `arn:aws:sns:us-east-1:123456789012:ResumeIQ-Recruiter-Alerts`).
4. Paste the ARN into `.env` as `SNS_TOPIC_ARN=...`.
5. On the topic page, click **Create subscription**:
   - **Protocol**: `Email`
   - **Endpoint**: Your recruiter email address
6. Open your email inbox and click **Confirm subscription**.
7. Test immediately using the **Send Test SNS Alert** button on `/aws-setup`.

### C. Amazon EC2 Deployment Guide

1. **Launch EC2 Instance**:
   - AMI: **Ubuntu Server 24.04 LTS** or **Amazon Linux 2023**
   - Instance Type: `t3.micro` or `t3.small`
   - IAM Instance Profile: `TalentPulseAI-EC2-Role`
   - Security Group Inbound Rules:
     - `SSH (22)` from your IP
     - `HTTP (80)` or `Custom TCP (5000)` from `0.0.0.0/0` (or your corporate CIDR)
2. **Connect & Install Dependencies**:
   ```bash
   ssh -i your-key.pem ubuntu@<EC2-PUBLIC-IP>
   sudo apt update && sudo apt install -y python3-pip python3-venv git
   cd /opt
   sudo git clone <your-repo-url> aws-resume-intelligence
   sudo chown -R ubuntu:ubuntu /opt/aws-resume-intelligence
   cd /opt/aws-resume-intelligence
   python3 -m venv venv
   source venv/bin/activate
   pip install -r requirements.txt
   ```
3. **Configure Environment**:
   ```bash
   cp .env.example .env
   nano .env
   # Set AWS_REGION=us-east-1, STORAGE_MODE=aws, SNS_TOPIC_ARN=<your-arn>
   ```
4. **Run with Gunicorn (Production WSGI Server)**:
   ```bash
   gunicorn -w 2 -b 0.0.0.0:5000 app:app
   ```
5. **Optional `systemd` Service for Auto-Restart (`/etc/systemd/system/talentpulse.service`)**:
   ```ini
   [Unit]
   Description=TalentPulse AI Flask Application
   After=network.target

   [Service]
   User=ubuntu
   WorkingDirectory=/opt/aws-resume-intelligence
   EnvironmentFile=/opt/aws-resume-intelligence/.env
   ExecStart=/opt/aws-resume-intelligence/venv/bin/gunicorn -w 2 -b 0.0.0.0:5000 app:app
   Restart=always

   [Install]
   WantedBy=multi-user.target
   ```
   Enable and start:
   ```bash
   sudo systemctl daemon-reload
   sudo systemctl enable --now talentpulse
   ```

---

## 6. REST API Reference

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/health` | EC2 / Load Balancer health check + active storage mode (`aws` or `local`) |
| `GET` | `/api/dashboard` | KPI counts, pipeline breakdown, top skills, recent candidates |
| `GET` / `POST` | `/api/jobs` | List active job roles or create a new requisition |
| `POST` | `/api/resumes/analyze` | Upload resume file or text, parse skills, compute ATS score, save to DynamoDB & trigger SNS |
| `GET` | `/api/candidates` | List/filter candidates (`?status=...&q=...`) |
| `GET` / `DELETE` | `/api/candidates/<id>` | Fetch candidate profile + audit history, or delete candidate |
| `PATCH` | `/api/candidates/<id>/status` | Update hiring status, record history event, send SNS alert |
| `POST` | `/api/candidates/<id>/notes` | Append a recruiter note to `ResumeIQ_CandidateHistory` |
| `POST` | `/api/chat` | Submit a natural-language query to the recruiter chatbot |
| `GET` | `/api/chat/history` | Retrieve chat logs for a `session_id` |
| `GET` | `/api/aws/status` | Live Boto3 diagnostic check for IAM, DynamoDB (4 tables), SNS, and EC2 |
| `POST` | `/api/aws/test-sns` | Dispatch a test notification to the configured Amazon SNS topic |

---

## 7. Local Quick-Start Guide

```bash
cd aws-resume-intelligence
python -m venv venv
# Windows PowerShell:
.\venv\Scripts\Activate.ps1
# macOS / Linux:
# source venv/bin/activate

pip install -r requirements.txt
python app.py
```

Open **http://localhost:5000** in your browser.
- Without AWS credentials, the app launches in **Local Sandbox Mode** pre-seeded with 4 job roles and 4 sample candidates so you can test every feature immediately.
- Once your 4 DynamoDB tables are created and AWS credentials (or EC2 IAM Role) are available, click **Refresh AWS Diagnostics** on `/aws-setup` (or restart `app.py`) to switch to **AWS DynamoDB Live** mode.
