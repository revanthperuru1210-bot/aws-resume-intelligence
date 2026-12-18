"""
TalentPulse AI - Serverless AWS Resume Screening & Recruiter Intelligence Platform
==================================================================================
Single-file Flask backend integrating:
  1. Amazon DynamoDB (4 purpose-built tables via Boto3)
  2. Amazon SNS (Real-time recruiter alerts via Boto3)
  3. AWS IAM (Caller identity & role verification via Boto3 STS/IAM)
  4. Amazon EC2 (Deployment readiness, health check & IMDSv2 awareness)

All frontend templates live inside `templates/` with inline CSS & JavaScript.
"""

import hashlib
import io
import json
import os
import re
import urllib.error
import urllib.request
import uuid
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal

import boto3
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError
from flask import Flask, jsonify, render_template, request

# Optional .env support
try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

# Optional PDF / DOCX parsers (falls back cleanly to UTF-8 text if unavailable)
try:
    from pypdf import PdfReader
except ImportError:
    PdfReader = None

try:
    from docx import Document as DocxDocument
except ImportError:
    DocxDocument = None


# ---------------------------------------------------------------------------
# Application Configuration
# ---------------------------------------------------------------------------
app = Flask(__name__, template_folder="templates")
app.config["SECRET_KEY"] = os.getenv("SECRET_KEY", "talentpulse-dev-secret-key")
app.config["MAX_CONTENT_LENGTH"] = 10 * 1024 * 1024  # 10 MB max upload size

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
LOCAL_STORE_PATH = os.path.join(BASE_DIR, "local_data.json")

AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
STORAGE_MODE = os.getenv("STORAGE_MODE", "auto").lower()  # auto | aws | local

CANDIDATES_TABLE_NAME = os.getenv("DYNAMODB_CANDIDATES_TABLE", "ResumeIQ_Candidates")
HISTORY_TABLE_NAME = os.getenv("DYNAMODB_HISTORY_TABLE", "ResumeIQ_CandidateHistory")
JOBS_TABLE_NAME = os.getenv("DYNAMODB_JOBS_TABLE", "ResumeIQ_JobRoles")
CHAT_TABLE_NAME = os.getenv("DYNAMODB_CHAT_TABLE", "ResumeIQ_ChatLogs")

SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "").strip()
SNS_HIGH_SCORE_THRESHOLD = int(os.getenv("SNS_HIGH_SCORE_THRESHOLD", "75"))

VALID_STATUSES = ["New", "Shortlisted", "Interview", "Hired", "Rejected"]


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def to_dynamodb_safe(value):
    """Recursively convert floats to Decimal so Boto3 DynamoDB accepts them."""
    if isinstance(value, float):
        return Decimal(str(round(value, 2)))
    if isinstance(value, dict):
        return {k: to_dynamodb_safe(v) for k, v in value.items()}
    if isinstance(value, list):
        return [to_dynamodb_safe(item) for item in value]
    return value


def from_dynamodb_safe(value):
    """Recursively convert DynamoDB Decimal values back to int/float for JSON."""
    if isinstance(value, Decimal):
        return int(value) if value % 1 == 0 else float(value)
    if isinstance(value, dict):
        return {k: from_dynamodb_safe(v) for k, v in value.items()}
    if isinstance(value, list):
        return [from_dynamodb_safe(item) for item in value]
    return value


# ---------------------------------------------------------------------------
# AWS Service Integration Manager (DynamoDB, SNS, IAM, EC2)
# ---------------------------------------------------------------------------
class AWSPlatformManager:
    """Manages Boto3 clients/resources for DynamoDB, SNS, IAM/STS, and EC2."""

    def __init__(self):
        self.region = AWS_REGION
        self.session = boto3.session.Session(region_name=self.region)
        self.dynamodb_resource = self.session.resource("dynamodb")
        self.dynamodb_client = self.session.client("dynamodb")
        self.sns_client = self.session.client("sns")
        self.sts_client = self.session.client("sts")
        self.iam_client = self.session.client("iam")

        # Connect all 4 DynamoDB tables using Boto3 Table resources
        self.candidates_table = self.dynamodb_resource.Table(CANDIDATES_TABLE_NAME)
        self.history_table = self.dynamodb_resource.Table(HISTORY_TABLE_NAME)
        self.jobs_table = self.dynamodb_resource.Table(JOBS_TABLE_NAME)
        self.chat_table = self.dynamodb_resource.Table(CHAT_TABLE_NAME)

        self.table_definitions = [
            {
                "name": CANDIDATES_TABLE_NAME,
                "partition_key": "candidate_id (String)",
                "sort_key": "None",
                "purpose": "Parsed candidate profiles, skills, ATS scores & status",
            },
            {
                "name": HISTORY_TABLE_NAME,
                "partition_key": "candidate_id (String)",
                "sort_key": "event_timestamp (String)",
                "purpose": "Centralized audit trail & candidate timeline events",
            },
            {
                "name": JOBS_TABLE_NAME,
                "partition_key": "job_id (String)",
                "sort_key": "None",
                "purpose": "Job requisitions, required skills & score thresholds",
            },
            {
                "name": CHAT_TABLE_NAME,
                "partition_key": "session_id (String)",
                "sort_key": "message_timestamp (String)",
                "purpose": "Recruiter chatbot conversation & insight logs",
            },
        ]

    def check_iam_identity(self) -> dict:
        """Verify AWS IAM identity using STS GetCallerIdentity."""
        try:
            identity = self.sts_client.get_caller_identity()
            arn = identity.get("Arn", "")
            account_id = identity.get("Account", "")
            identity_type = "IAM Role / Assumed Role" if ":assumed-role/" in arn else "IAM User"

            attached_policies = []
            if ":user/" in arn:
                username = arn.split(":user/")[-1].split("/")[-1]
                try:
                    resp = self.iam_client.list_attached_user_policies(UserName=username)
                    attached_policies = [p["PolicyName"] for p in resp.get("AttachedPolicies", [])]
                except ClientError:
                    attached_policies = ["Policy listing restricted (least privilege)"]

            return {
                "connected": True,
                "account_id": account_id,
                "arn": arn,
                "identity_type": identity_type,
                "attached_policies": attached_policies,
                "error": None,
            }
        except (NoCredentialsError, ClientError, BotoCoreError) as exc:
            return {
                "connected": False,
                "account_id": None,
                "arn": None,
                "identity_type": "Not Configured",
                "attached_policies": [],
                "error": str(exc),
            }

    def check_dynamodb_tables(self) -> dict:
        """Check availability and item counts of the 4 DynamoDB tables."""
        results = []
        all_ready = True
        for table_def in self.table_definitions:
            table_name = table_def["name"]
            try:
                desc = self.dynamodb_client.describe_table(TableName=table_name)["Table"]
                results.append(
                    {
                        **table_def,
                        "status": desc.get("TableStatus", "UNKNOWN"),
                        "item_count": desc.get("ItemCount", 0),
                        "ready": desc.get("TableStatus") == "ACTIVE",
                        "error": None,
                    }
                )
                if desc.get("TableStatus") != "ACTIVE":
                    all_ready = False
            except (NoCredentialsError, ClientError, BotoCoreError) as exc:
                all_ready = False
                results.append(
                    {
                        **table_def,
                        "status": "UNAVAILABLE",
                        "item_count": 0,
                        "ready": False,
                        "error": str(exc),
                    }
                )
        return {"all_ready": all_ready, "tables": results}

    def check_sns_status(self) -> dict:
        """Verify Amazon SNS topic connectivity."""
        if not SNS_TOPIC_ARN:
            return {
                "configured": False,
                "ready": False,
                "topic_arn": "",
                "subscriptions_confirmed": 0,
                "error": "SNS_TOPIC_ARN is not set in environment variables.",
            }
        try:
            attrs = self.sns_client.get_topic_attributes(TopicArn=SNS_TOPIC_ARN).get(
                "Attributes", {}
            )
            return {
                "configured": True,
                "ready": True,
                "topic_arn": SNS_TOPIC_ARN,
                "subscriptions_confirmed": int(attrs.get("SubscriptionsConfirmed", 0)),
                "subscriptions_pending": int(attrs.get("SubscriptionsPending", 0)),
                "error": None,
            }
        except (NoCredentialsError, ClientError, BotoCoreError) as exc:
            return {
                "configured": True,
                "ready": False,
                "topic_arn": SNS_TOPIC_ARN,
                "subscriptions_confirmed": 0,
                "error": str(exc),
            }

    def check_ec2_environment(self) -> dict:
        """Safely detect if running on Amazon EC2 via IMDSv2 (fast 0.3s timeout)."""
        base_url = "http://169.254.169.254/latest"
        try:
            token_req = urllib.request.Request(
                f"{base_url}/api/token",
                method="PUT",
                headers={"X-aws-ec2-metadata-token-ttl-seconds": "60"},
            )
            with urllib.request.urlopen(token_req, timeout=0.3) as resp:
                token = resp.read().decode("utf-8")

            def fetch_meta(path: str) -> str:
                req = urllib.request.Request(
                    f"{base_url}/meta-data/{path}",
                    headers={"X-aws-ec2-metadata-token": token},
                )
                with urllib.request.urlopen(req, timeout=0.3) as r:
                    return r.read().decode("utf-8")

            return {
                "on_ec2": True,
                "instance_id": fetch_meta("instance-id"),
                "instance_type": fetch_meta("instance-type"),
                "availability_zone": fetch_meta("placement/availability-zone"),
                "host_mode": "Amazon EC2 Instance",
            }
        except (urllib.error.URLError, TimeoutError, OSError):
            return {
                "on_ec2": False,
                "instance_id": None,
                "instance_type": None,
                "availability_zone": None,
                "host_mode": "Local / Non-EC2 Environment (EC2-ready via Gunicorn/Flask)",
            }

    def publish_sns_alert(self, subject: str, message: str) -> dict:
        """Publish an alert to Amazon SNS, or log a simulated alert if unconfigured."""
        if not SNS_TOPIC_ARN:
            return {
                "sent": False,
                "simulated": True,
                "message_id": f"sim-{uuid.uuid4().hex[:10]}",
                "detail": "SNS_TOPIC_ARN not set; alert logged locally.",
            }
        try:
            response = self.sns_client.publish(
                TopicArn=SNS_TOPIC_ARN,
                Subject=subject[:100],  # SNS Subject max length is 100 chars
                Message=message,
            )
            return {
                "sent": True,
                "simulated": False,
                "message_id": response.get("MessageId"),
                "detail": f"Published to {SNS_TOPIC_ARN}",
            }
        except (NoCredentialsError, ClientError, BotoCoreError) as exc:
            return {
                "sent": False,
                "simulated": True,
                "message_id": f"sim-{uuid.uuid4().hex[:10]}",
                "detail": f"SNS publish fallback ({exc})",
            }

    def get_full_status(self) -> dict:
        """Return consolidated status for IAM, DynamoDB, SNS, and EC2."""
        return {
            "region": self.region,
            "iam": self.check_iam_identity(),
            "dynamodb": self.check_dynamodb_tables(),
            "sns": self.check_sns_status(),
            "ec2": self.check_ec2_environment(),
        }


aws_manager = AWSPlatformManager()


# ---------------------------------------------------------------------------
# Seed Data for Local Mode & Initial Job Roles
# ---------------------------------------------------------------------------
DEFAULT_JOB_ROLES = [
    {
        "job_id": "job_cloud_backend",
        "title": "AWS Cloud Backend Engineer",
        "department": "Platform Engineering",
        "required_skills": ["Python", "AWS", "DynamoDB", "Flask", "REST API", "Docker"],
        "preferred_skills": ["SNS", "IAM", "EC2", "Terraform", "CI/CD", "PostgreSQL"],
        "min_experience": 2,
        "min_score_alert": 75,
        "is_active": True,
        "created_at": "2026-12-01T09:00:00Z",
    },
    {
        "job_id": "job_fullstack_dev",
        "title": "Full-Stack Web Developer",
        "department": "Product Engineering",
        "required_skills": ["JavaScript", "HTML", "CSS", "Python", "SQL", "Git"],
        "preferred_skills": ["React", "Flask", "Node.js", "AWS", "TypeScript"],
        "min_experience": 2,
        "min_score_alert": 75,
        "is_active": True,
        "created_at": "2026-12-02T10:30:00Z",
    },
    {
        "job_id": "job_devops_sre",
        "title": "DevOps & Site Reliability Engineer",
        "department": "Cloud Infrastructure",
        "required_skills": ["AWS", "Linux", "Docker", "Kubernetes", "CI/CD", "Terraform"],
        "preferred_skills": ["EC2", "IAM", "Python", "Monitoring", "Prometheus"],
        "min_experience": 3,
        "min_score_alert": 80,
        "is_active": True,
        "created_at": "2026-12-03T11:15:00Z",
    },
    {
        "job_id": "job_data_ai",
        "title": "Applied AI & Data Engineer",
        "department": "Data Science",
        "required_skills": ["Python", "Machine Learning", "SQL", "NLP", "Pandas"],
        "preferred_skills": ["AWS", "DynamoDB", "TensorFlow", "PyTorch", "FastAPI"],
        "min_experience": 2,
        "min_score_alert": 75,
        "is_active": True,
        "created_at": "2026-12-04T14:00:00Z",
    },
]

DEFAULT_CANDIDATES = [
    {
        "candidate_id": "cand_demo_101",
        "full_name": "Aarav Sharma",
        "email": "aarav.sharma@example.com",
        "phone": "+1-415-555-0142",
        "target_role_id": "job_cloud_backend",
        "target_role": "AWS Cloud Backend Engineer",
        "skills": ["Python", "AWS", "DynamoDB", "Flask", "Docker", "SNS", "IAM", "EC2", "REST API"],
        "experience_years": 4,
        "education": "B.Tech in Computer Science",
        "match_score": 94,
        "status": "Shortlisted",
        "filename": "aarav_sharma_resume.pdf",
        "file_hash": "a94a8fe5ccb19ba61c4c0873d391e987982fbbd3",
        "resume_summary": "4 years building serverless Python/Flask microservices on AWS with DynamoDB, SNS, IAM, and EC2 deployment pipelines.",
        "strengths": [
            "Matched all 6 required skills (Python, AWS, DynamoDB, Flask, REST API, Docker)",
            "Strong AWS integration experience (SNS, IAM, EC2)",
            "Exceeds minimum 2+ years experience requirement (4 yrs)",
        ],
        "gaps": ["Missing preferred skill: Terraform"],
        "created_at": "2026-12-15T08:20:00Z",
        "updated_at": "2026-12-16T10:05:00Z",
    },
    {
        "candidate_id": "cand_demo_102",
        "full_name": "Maya Patel",
        "email": "maya.patel@example.com",
        "phone": "+1-206-555-0188",
        "target_role_id": "job_fullstack_dev",
        "target_role": "Full-Stack Web Developer",
        "skills": ["JavaScript", "HTML", "CSS", "Python", "Flask", "React", "SQL", "Git", "AWS"],
        "experience_years": 3,
        "education": "M.S. in Software Engineering",
        "match_score": 91,
        "status": "Interview",
        "filename": "maya_patel_cv.docx",
        "file_hash": "b10a8db164e0754105b7a99be72e3fe5",
        "resume_summary": "Full-stack engineer experienced in responsive HTML/CSS/JS interfaces, React SPAs, and Python Flask APIs backed by SQL and AWS.",
        "strengths": [
            "Matched all 6 required skills for Full-Stack Web Developer",
            "Advanced degree (M.S. in Software Engineering)",
        ],
        "gaps": ["Missing preferred skill: TypeScript"],
        "created_at": "2026-12-15T12:40:00Z",
        "updated_at": "2026-12-17T09:15:00Z",
    },
    {
        "candidate_id": "cand_demo_103",
        "full_name": "Liam Chen",
        "email": "liam.chen@example.com",
        "phone": "+1-650-555-0193",
        "target_role_id": "job_devops_sre",
        "target_role": "DevOps & Site Reliability Engineer",
        "skills": ["AWS", "Linux", "Docker", "Kubernetes", "CI/CD", "Terraform", "EC2", "IAM", "Python"],
        "experience_years": 5,
        "education": "B.S. in Information Technology",
        "match_score": 96,
        "status": "Hired",
        "filename": "liam_chen_sre.txt",
        "file_hash": "c3499c2729730a7f807efb8676a92dcb6f8a3f8f",
        "resume_summary": "Senior SRE with 5 years managing Kubernetes clusters, Terraform IaC, AWS IAM least-privilege policies, and high-availability EC2 workloads.",
        "strengths": [
            "100% match on required infrastructure skills",
            "5 years production SRE experience",
        ],
        "gaps": ["Missing preferred skill: Prometheus"],
        "created_at": "2026-12-14T15:10:00Z",
        "updated_at": "2026-12-17T16:45:00Z",
    },
    {
        "candidate_id": "cand_demo_104",
        "full_name": "Sofia Rodriguez",
        "email": "sofia.rodriguez@example.com",
        "phone": "+1-312-555-0117",
        "target_role_id": "job_data_ai",
        "target_role": "Applied AI & Data Engineer",
        "skills": ["Python", "Machine Learning", "NLP", "Pandas", "SQL", "AWS"],
        "experience_years": 2,
        "education": "M.S. in Data Science",
        "match_score": 82,
        "status": "New",
        "filename": "sofia_rodriguez_resume.pdf",
        "file_hash": "d8e8fca2dc0f896fd7cb4cb0031ba249",
        "resume_summary": "Data & NLP engineer skilled in Python, Pandas, text classification pipelines, and deploying ML inference endpoints on AWS.",
        "strengths": [
            "Matched all 5 required data science skills",
            "Relevant NLP and AWS cloud background",
        ],
        "gaps": ["Missing preferred skills: DynamoDB, PyTorch"],
        "created_at": "2026-12-17T14:00:00Z",
        "updated_at": "2026-12-17T14:00:00Z",
    },
]

DEFAULT_HISTORY = [
    {
        "candidate_id": "cand_demo_101",
        "event_timestamp": "2026-12-15T08:20:00Z#evt1",
        "event_id": "evt1",
        "event_type": "UPLOADED",
        "actor": "Recruiter Portal",
        "details": "Resume 'aarav_sharma_resume.pdf' uploaded and hashed for secure storage.",
        "previous_status": "",
        "new_status": "New",
    },
    {
        "candidate_id": "cand_demo_101",
        "event_timestamp": "2026-12-15T08:20:02Z#evt2",
        "event_id": "evt2",
        "event_type": "PARSED",
        "actor": "ResumeIQ Analyzer",
        "details": "Scored 94% for AWS Cloud Backend Engineer. Extracted 9 skills.",
        "previous_status": "New",
        "new_status": "New",
    },
    {
        "candidate_id": "cand_demo_101",
        "event_timestamp": "2026-12-16T10:05:00Z#evt3",
        "event_type": "STATUS_CHANGED",
        "event_id": "evt3",
        "actor": "Lead Recruiter",
        "details": "Moved to Shortlisted after technical screen review.",
        "previous_status": "New",
        "new_status": "Shortlisted",
    },
    {
        "candidate_id": "cand_demo_102",
        "event_timestamp": "2026-12-15T12:40:00Z#evt4",
        "event_id": "evt4",
        "event_type": "UPLOADED",
        "actor": "Recruiter Portal",
        "details": "Resume 'maya_patel_cv.docx' parsed with 91% match score.",
        "previous_status": "",
        "new_status": "New",
    },
    {
        "candidate_id": "cand_demo_102",
        "event_timestamp": "2026-12-17T09:15:00Z#evt5",
        "event_id": "evt5",
        "event_type": "STATUS_CHANGED",
        "event_id_ref": "evt5",
        "actor": "Hiring Manager",
        "details": "Scheduled system design interview; SNS notification dispatched.",
        "previous_status": "Shortlisted",
        "new_status": "Interview",
    },
]


# ---------------------------------------------------------------------------
# Unified Data Repository (DynamoDB via Boto3 OR Local JSON Fallback)
# ---------------------------------------------------------------------------
class DataRepository:
    """Routes reads/writes to Amazon DynamoDB when active, else Local JSON."""

    def __init__(self, aws: AWSPlatformManager):
        self.aws = aws
        self._active_mode = None

    def get_mode(self) -> str:
        """Determine whether to use 'aws' (DynamoDB) or 'local' (JSON fallback)."""
        if STORAGE_MODE == "local":
            self._active_mode = "local"
            return "local"
        if STORAGE_MODE == "aws":
            self._active_mode = "aws"
            return "aws"

        # Auto mode: use DynamoDB if all 4 tables are reachable and ACTIVE
        if self._active_mode is None:
            db_check = self.aws.check_dynamodb_tables()
            self._active_mode = "aws" if db_check["all_ready"] else "local"
        return self._active_mode

    def refresh_mode(self) -> str:
        """Re-evaluate storage mode (useful after user creates tables in AWS Console)."""
        self._active_mode = None
        return self.get_mode()

    # -- Local JSON Helpers -------------------------------------------------
    def _read_local(self) -> dict:
        if not os.path.exists(LOCAL_STORE_PATH):
            seed = {
                "jobs": list(DEFAULT_JOB_ROLES),
                "candidates": list(DEFAULT_CANDIDATES),
                "history": list(DEFAULT_HISTORY),
                "chat_logs": [],
            }
            self._write_local(seed)
            return seed
        with open(LOCAL_STORE_PATH, "r", encoding="utf-8") as fh:
            return json.load(fh)

    def _write_local(self, data: dict) -> None:
        with open(LOCAL_STORE_PATH, "w", encoding="utf-8") as fh:
            json.dump(data, fh, indent=2)

    # -- Job Roles Operations -----------------------------------------------
    def list_jobs(self) -> list:
        if self.get_mode() == "aws":
            resp = self.aws.jobs_table.scan()
            items = from_dynamodb_safe(resp.get("Items", []))
            if not items:
                # Seed default job roles into DynamoDB on first run
                for job in DEFAULT_JOB_ROLES:
                    self.aws.jobs_table.put_item(Item=to_dynamodb_safe(job))
                return list(DEFAULT_JOB_ROLES)
            return sorted(items, key=lambda j: j.get("title", ""))

        data = self._read_local()
        return sorted(data.get("jobs", []), key=lambda j: j.get("title", ""))

    def get_job(self, job_id: str):
        if self.get_mode() == "aws":
            resp = self.aws.jobs_table.get_item(Key={"job_id": job_id})
            item = resp.get("Item")
            return from_dynamodb_safe(item) if item else None

        for job in self.list_jobs():
            if job.get("job_id") == job_id:
                return job
        return None

    def create_job(self, job_data: dict) -> dict:
        job_id = job_data.get("job_id") or f"job_{uuid.uuid4().hex[:8]}"
        record = {
            "job_id": job_id,
            "title": job_data["title"].strip(),
            "department": job_data.get("department", "Engineering").strip(),
            "required_skills": job_data.get("required_skills", []),
            "preferred_skills": job_data.get("preferred_skills", []),
            "min_experience": int(job_data.get("min_experience", 1)),
            "min_score_alert": int(job_data.get("min_score_alert", SNS_HIGH_SCORE_THRESHOLD)),
            "is_active": True,
            "created_at": utc_now_iso(),
        }
        if self.get_mode() == "aws":
            self.aws.jobs_table.put_item(Item=to_dynamodb_safe(record))
        else:
            data = self._read_local()
            data.setdefault("jobs", []).append(record)
            self._write_local(data)
        return record

    # -- Candidate Operations -----------------------------------------------
    def list_candidates(self, status_filter: str = "", search_query: str = "") -> list:
        if self.get_mode() == "aws":
            resp = self.aws.candidates_table.scan()
            items = from_dynamodb_safe(resp.get("Items", []))
        else:
            items = self._read_local().get("candidates", [])

        if status_filter and status_filter != "All":
            items = [c for c in items if c.get("status", "").lower() == status_filter.lower()]

        if search_query:
            q = search_query.lower().strip()
            items = [
                c
                for c in items
                if q in c.get("full_name", "").lower()
                or q in c.get("email", "").lower()
                or q in c.get("target_role", "").lower()
                or any(q in skill.lower() for skill in c.get("skills", []))
            ]

        return sorted(items, key=lambda c: c.get("created_at", ""), reverse=True)

    def get_candidate(self, candidate_id: str):
        if self.get_mode() == "aws":
            resp = self.aws.candidates_table.get_item(Key={"candidate_id": candidate_id})
            item = resp.get("Item")
            return from_dynamodb_safe(item) if item else None

        for cand in self._read_local().get("candidates", []):
            if cand.get("candidate_id") == candidate_id:
                return cand
        return None

    def save_candidate(self, candidate: dict) -> dict:
        if self.get_mode() == "aws":
            self.aws.candidates_table.put_item(Item=to_dynamodb_safe(candidate))
        else:
            data = self._read_local()
            candidates = data.setdefault("candidates", [])
            candidates = [c for c in candidates if c.get("candidate_id") != candidate["candidate_id"]]
            candidates.insert(0, candidate)
            data["candidates"] = candidates
            self._write_local(data)
        return candidate

    def update_candidate_status(self, candidate_id: str, new_status: str, note: str = ""):
        cand = self.get_candidate(candidate_id)
        if not cand:
            return None

        prev_status = cand.get("status", "New")
        now = utc_now_iso()

        if self.get_mode() == "aws":
            self.aws.candidates_table.update_item(
                Key={"candidate_id": candidate_id},
                UpdateExpression="SET #st = :s, updated_at = :u",
                ExpressionAttributeNames={"#st": "status"},
                ExpressionAttributeValues={":s": new_status, ":u": now},
            )
            cand["status"] = new_status
            cand["updated_at"] = now
        else:
            data = self._read_local()
            for item in data.get("candidates", []):
                if item.get("candidate_id") == candidate_id:
                    item["status"] = new_status
                    item["updated_at"] = now
                    cand = item
                    break
            self._write_local(data)

        details = f"Status changed from {prev_status} to {new_status}."
        if note:
            details += f" Note: {note}"
        self.add_history_event(
            candidate_id=candidate_id,
            event_type="STATUS_CHANGED",
            details=details,
            actor="Recruiter",
            previous_status=prev_status,
            new_status=new_status,
        )
        return cand

    def delete_candidate(self, candidate_id: str) -> bool:
        if self.get_mode() == "aws":
            self.aws.candidates_table.delete_item(Key={"candidate_id": candidate_id})
            return True

        data = self._read_local()
        before = len(data.get("candidates", []))
        data["candidates"] = [
            c for c in data.get("candidates", []) if c.get("candidate_id") != candidate_id
        ]
        data["history"] = [
            h for h in data.get("history", []) if h.get("candidate_id") != candidate_id
        ]
        self._write_local(data)
        return len(data["candidates"]) < before

    # -- Candidate History Operations ---------------------------------------
    def add_history_event(
        self,
        candidate_id: str,
        event_type: str,
        details: str,
        actor: str = "System",
        previous_status: str = "",
        new_status: str = "",
    ) -> dict:
        event_id = f"evt_{uuid.uuid4().hex[:8]}"
        event = {
            "candidate_id": candidate_id,
            "event_timestamp": f"{utc_now_iso()}#{event_id}",
            "event_id": event_id,
            "event_type": event_type,
            "actor": actor,
            "details": details,
            "previous_status": previous_status,
            "new_status": new_status,
        }
        if self.get_mode() == "aws":
            self.aws.history_table.put_item(Item=to_dynamodb_safe(event))
        else:
            data = self._read_local()
            data.setdefault("history", []).append(event)
            self._write_local(data)
        return event

    def get_candidate_history(self, candidate_id: str) -> list:
        if self.get_mode() == "aws":
            from boto3.dynamodb.conditions import Key

            resp = self.aws.history_table.query(
                KeyConditionExpression=Key("candidate_id").eq(candidate_id),
                ScanIndexForward=False,
            )
            return from_dynamodb_safe(resp.get("Items", []))

        events = [
            h for h in self._read_local().get("history", []) if h.get("candidate_id") == candidate_id
        ]
        return sorted(events, key=lambda e: e.get("event_timestamp", ""), reverse=True)

    # -- Chatbot Logs Operations --------------------------------------------
    def save_chat_message(
        self, session_id: str, query_text: str, response_text: str, matched_ids: list
    ) -> dict:
        msg_id = uuid.uuid4().hex[:6]
        entry = {
            "session_id": session_id,
            "message_timestamp": f"{utc_now_iso()}#{msg_id}",
            "sender": "recruiter_and_assistant",
            "query_text": query_text,
            "response_text": response_text,
            "matched_candidate_ids": matched_ids,
        }
        if self.get_mode() == "aws":
            self.aws.chat_table.put_item(Item=to_dynamodb_safe(entry))
        else:
            data = self._read_local()
            data.setdefault("chat_logs", []).append(entry)
            self._write_local(data)
        return entry

    def get_chat_history(self, session_id: str) -> list:
        if self.get_mode() == "aws":
            from boto3.dynamodb.conditions import Key

            resp = self.aws.chat_table.query(
                KeyConditionExpression=Key("session_id").eq(session_id),
                ScanIndexForward=True,
            )
            return from_dynamodb_safe(resp.get("Items", []))

        logs = [
            m for m in self._read_local().get("chat_logs", []) if m.get("session_id") == session_id
        ]
        return sorted(logs, key=lambda m: m.get("message_timestamp", ""))


repo = DataRepository(aws_manager)


# ---------------------------------------------------------------------------
# Resume Parser & ATS Scoring Engine
# ---------------------------------------------------------------------------
SKILL_ALIASES = {
    "python": "Python",
    "py": "Python",
    "flask": "Flask",
    "django": "Django",
    "fastapi": "FastAPI",
    "aws": "AWS",
    "amazon web services": "AWS",
    "dynamodb": "DynamoDB",
    "sns": "SNS",
    "iam": "IAM",
    "ec2": "EC2",
    "s3": "S3",
    "lambda": "AWS Lambda",
    "boto3": "Boto3",
    "docker": "Docker",
    "kubernetes": "Kubernetes",
    "k8s": "Kubernetes",
    "terraform": "Terraform",
    "ci/cd": "CI/CD",
    "github actions": "CI/CD",
    "jenkins": "CI/CD",
    "linux": "Linux",
    "javascript": "JavaScript",
    "js": "JavaScript",
    "typescript": "TypeScript",
    "ts": "TypeScript",
    "react": "React",
    "reactjs": "React",
    "node.js": "Node.js",
    "nodejs": "Node.js",
    "html": "HTML",
    "html5": "HTML",
    "css": "CSS",
    "css3": "CSS",
    "sql": "SQL",
    "postgresql": "PostgreSQL",
    "postgres": "PostgreSQL",
    "mysql": "MySQL",
    "mongodb": "MongoDB",
    "git": "Git",
    "rest api": "REST API",
    "restful": "REST API",
    "graphql": "GraphQL",
    "machine learning": "Machine Learning",
    "nlp": "NLP",
    "natural language processing": "NLP",
    "pandas": "Pandas",
    "numpy": "NumPy",
    "tensorflow": "TensorFlow",
    "pytorch": "PyTorch",
    "java": "Java",
    "c++": "C++",
    "go": "Go",
    "golang": "Go",
    "prometheus": "Prometheus",
    "monitoring": "Monitoring",
    "cloudwatch": "CloudWatch",
    "agile": "Agile",
    "microservices": "Microservices",
    "serverless": "Serverless",
}


def extract_text_from_upload(file_bytes: bytes, filename: str) -> str:
    """Extract plain text from .txt, .md, .pdf, or .docx files safely."""
    ext = os.path.splitext(filename.lower())[1]
    if ext == ".pdf" and PdfReader is not None:
        try:
            reader = PdfReader(io.BytesIO(file_bytes))
            pages = [page.extract_text() or "" for page in reader.pages]
            text = "\n".join(pages).strip()
            if text:
                return text
        except Exception:
            pass

    if ext == ".docx" and DocxDocument is not None:
        try:
            doc = DocxDocument(io.BytesIO(file_bytes))
            text = "\n".join(p.text for p in doc.paragraphs).strip()
            if text:
                return text
        except Exception:
            pass

    return file_bytes.decode("utf-8", errors="ignore")


def parse_and_score_resume(raw_text: str, filename: str, job_role: dict) -> dict:
    """Parse resume fields, extract skills, and compute an ATS match score."""
    cleaned_text = raw_text.strip()
    lines = [line.strip() for line in cleaned_text.splitlines() if line.strip()]

    # 1. Extract Email & Phone
    email_match = re.search(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", cleaned_text)
    email = email_match.group(0) if email_match else "not-provided@unknown.com"

    phone_match = re.search(r"(\+?\d[\d\s\-().]{7,16}\d)", cleaned_text)
    phone = phone_match.group(1).strip() if phone_match else "Not Provided"

    # 2. Extract Candidate Name from top lines
    ignore_headers = {"resume", "curriculum vitae", "cv", "profile", "contact"}
    full_name = "Unnamed Candidate"
    for line in lines[:5]:
        if "@" in line or any(ch.isdigit() for ch in line):
            continue
        if line.lower().strip(":- ") in ignore_headers:
            continue
        words = line.split()
        if 2 <= len(words) <= 4 and all(len(w) <= 20 for w in words):
            full_name = line.title()
            break
    if full_name == "Unnamed Candidate" and filename:
        base = os.path.splitext(filename)[0].replace("_", " ").replace("-", " ")
        full_name = re.sub(r"\b(resume|cv)\b", "", base, flags=re.IGNORECASE).strip().title() or "Unnamed Candidate"

    # 3. Extract Skills
    lower_text = cleaned_text.lower()
    detected_skills = []
    for alias, canonical in SKILL_ALIASES.items():
        pattern = r"(?<![a-z0-9])" + re.escape(alias) + r"(?![a-z0-9])"
        if re.search(pattern, lower_text) and canonical not in detected_skills:
            detected_skills.append(canonical)

    # 4. Extract Years of Experience
    exp_years = 0
    exp_matches = re.findall(r"(\d{1,2})\s*\+?\s*(?:years?|yrs?)(?:\s+of)?\s*(?:experience|exp)?", lower_text)
    if exp_matches:
        exp_years = max(int(y) for y in exp_matches if int(y) <= 40)
    else:
        year_ranges = re.findall(r"(20\d{2})\s*[-–to]+\s*(20\d{2}|present|current)", lower_text)
        if year_ranges:
            current_year = datetime.now().year
            total = 0
            for start_s, end_s in year_ranges:
                start_y = int(start_s)
                end_y = current_year if end_s in ("present", "current") else int(end_s)
                if 0 <= (end_y - start_y) <= 25:
                    total += max(1, end_y - start_y)
            exp_years = min(total, 25)

    # 5. Extract Education
    edu_keywords = [
        ("Ph.D.", r"\b(ph\.?d|doctorate)\b"),
        ("M.S. / Master's", r"\b(m\.?s\.?|m\.?tech|master'?s|mba)\b"),
        ("B.S. / B.Tech / Bachelor's", r"\b(b\.?s\.?|b\.?tech|b\.?e\.?|bachelor'?s)\b"),
    ]
    education = "Not Specified"
    for label, pattern in edu_keywords:
        if re.search(pattern, lower_text):
            education = label
            break

    # 6. Score Against Target Job Role
    req_skills = job_role.get("required_skills", [])
    pref_skills = job_role.get("preferred_skills", [])
    min_exp = int(job_role.get("min_experience", 1))

    skill_set_lower = {s.lower() for s in detected_skills}
    matched_req = [s for s in req_skills if s.lower() in skill_set_lower]
    missing_req = [s for s in req_skills if s.lower() not in skill_set_lower]
    matched_pref = [s for s in pref_skills if s.lower() in skill_set_lower]
    missing_pref = [s for s in pref_skills if s.lower() not in skill_set_lower]

    req_score = (len(matched_req) / max(len(req_skills), 1)) * 60
    pref_score = (len(matched_pref) / max(len(pref_skills), 1)) * 20 if pref_skills else 20
    exp_ratio = min(exp_years / max(min_exp, 1), 1.0) if min_exp > 0 else 1.0
    exp_score = exp_ratio * 20

    match_score = round(min(req_score + pref_score + exp_score, 100))

    strengths = []
    if matched_req:
        strengths.append(f"Matched {len(matched_req)}/{len(req_skills)} required skills ({', '.join(matched_req)})")
    if matched_pref:
        strengths.append(f"Bonus preferred skills: {', '.join(matched_pref)}")
    if exp_years >= min_exp:
        strengths.append(f"Meets experience target ({exp_years} yrs vs {min_exp}+ yrs required)")

    gaps = []
    if missing_req:
        gaps.append(f"Missing required skills: {', '.join(missing_req)}")
    if missing_pref:
        gaps.append(f"Missing preferred skills: {', '.join(missing_pref[:3])}")
    if exp_years < min_exp:
        gaps.append(f"Experience ({exp_years} yrs) is below {min_exp} yrs target")

    summary_skills = ", ".join(detected_skills[:6]) if detected_skills else "general background"
    resume_summary = (
        f"{full_name} ({exp_years} yrs experience, {education}) evaluated for "
        f"{job_role.get('title', 'Open Role')} with {match_score}% match. Core skills: {summary_skills}."
    )

    file_hash = hashlib.sha256(cleaned_text.encode("utf-8")).hexdigest()[:32]
    now = utc_now_iso()

    return {
        "candidate_id": f"cand_{uuid.uuid4().hex[:8]}",
        "full_name": full_name,
        "email": email,
        "phone": phone,
        "target_role_id": job_role.get("job_id", ""),
        "target_role": job_role.get("title", "General Role"),
        "skills": detected_skills,
        "experience_years": exp_years,
        "education": education,
        "match_score": match_score,
        "status": "New",
        "filename": filename or "pasted_resume.txt",
        "file_hash": file_hash,
        "resume_summary": resume_summary,
        "strengths": strengths,
        "gaps": gaps,
        "raw_excerpt": cleaned_text[:800],
        "created_at": now,
        "updated_at": now,
    }


# ---------------------------------------------------------------------------
# Intelligent Recruiter Chatbot Engine
# ---------------------------------------------------------------------------
def answer_recruiter_query(query: str) -> dict:
    """Analyze natural-language recruiter questions against live candidate data."""
    q = query.strip().lower()
    candidates = repo.list_candidates()
    jobs = repo.list_jobs()

    if not candidates:
        return {
            "reply": "There are no candidates in the database yet. Upload a resume first to start screening!",
            "matched_candidates": [],
            "suggestions": ["Open Resume Upload", "What job roles are active?"],
        }

    # 1. Pipeline Summary / Statistics
    if any(k in q for k in ["summary", "overview", "how many", "stats", "pipeline", "count"]):
        status_counts = Counter(c.get("status", "New") for c in candidates)
        avg_score = round(sum(c.get("match_score", 0) for c in candidates) / len(candidates), 1)
        top_cand = max(candidates, key=lambda c: c.get("match_score", 0))
        breakdown = ", ".join(f"{st}: {status_counts.get(st, 0)}" for st in VALID_STATUSES)
        reply = (
            f"You currently have {len(candidates)} candidates across {len(jobs)} active job roles "
            f"(average match score: {avg_score}%). Pipeline breakdown — {breakdown}. "
            f"Highest scoring candidate is {top_cand['full_name']} ({top_cand['match_score']}% for {top_cand['target_role']})."
        )
        return {
            "reply": reply,
            "matched_candidates": [top_cand],
            "suggestions": ["Who are the top 3 candidates?", "Show shortlisted candidates", "Who knows Python and AWS?"],
        }

    # 2. Job Roles Query
    if any(k in q for k in ["job role", "open role", "positions", "requisition", "jobs"]):
        lines = [f"• {j['title']} ({j['department']}) — Required: {', '.join(j.get('required_skills', []))}" for j in jobs]
        return {
            "reply": f"There are {len(jobs)} active job requisitions:\n" + "\n".join(lines),
            "matched_candidates": [],
            "suggestions": ["Who are the top candidates?", "Pipeline summary"],
        }

    # 3. Specific Candidate Lookup by Name
    for cand in candidates:
        name_parts = [p for p in cand.get("full_name", "").lower().split() if len(p) > 2]
        if cand.get("full_name", "").lower() in q or any(part in q for part in name_parts):
            history = repo.get_candidate_history(cand["candidate_id"])
            hist_summary = (
                f" Latest activity: {history[0]['details']}" if history else " No timeline events yet."
            )
            reply = (
                f"{cand['full_name']} ({cand['status']}) — {cand['match_score']}% match for {cand['target_role']}. "
                f"Experience: {cand.get('experience_years', 0)} yrs | Education: {cand.get('education', 'N/A')}. "
                f"Skills: {', '.join(cand.get('skills', []))}.{hist_summary}"
            )
            return {
                "reply": reply,
                "matched_candidates": [cand],
                "suggestions": ["Compare top 2 candidates", "Pipeline summary"],
            }

    # 4. Status Filter Query (shortlisted, interview, hired, new, rejected)
    for st in VALID_STATUSES:
        if st.lower() in q:
            filtered = [c for c in candidates if c.get("status", "").lower() == st.lower()]
            if not filtered:
                return {
                    "reply": f"No candidates currently have status '{st}'.",
                    "matched_candidates": [],
                    "suggestions": ["Pipeline summary", "Who are the top 3 candidates?"],
                }
            names = ", ".join(f"{c['full_name']} ({c['match_score']}%)" for c in filtered)
            return {
                "reply": f"Found {len(filtered)} candidate(s) in '{st}' stage: {names}.",
                "matched_candidates": filtered[:5],
                "suggestions": ["Who knows Python and AWS?", "Pipeline summary"],
            }

    # 5. Skill-based Search
    requested_skills = []
    for alias, canonical in SKILL_ALIASES.items():
        if re.search(r"(?<![a-z0-9])" + re.escape(alias) + r"(?![a-z0-9])", q):
            if canonical not in requested_skills:
                requested_skills.append(canonical)

    if requested_skills:
        req_lower = {s.lower() for s in requested_skills}
        scored_matches = []
        for c in candidates:
            c_skills = {s.lower() for s in c.get("skills", [])}
            overlap = req_lower.intersection(c_skills)
            if overlap:
                scored_matches.append((len(overlap), c.get("match_score", 0), c))
        scored_matches.sort(key=lambda x: (x[0], x[1]), reverse=True)
        matched = [item[2] for item in scored_matches]

        if not matched:
            return {
                "reply": f"No candidates matched the skill(s): {', '.join(requested_skills)}.",
                "matched_candidates": [],
                "suggestions": ["Who are the top 3 candidates?", "Pipeline summary"],
            }
        summary_list = ", ".join(
            f"{c['full_name']} ({c['match_score']}%, {c['status']})" for c in matched[:5]
        )
        return {
            "reply": f"Found {len(matched)} candidate(s) with {', '.join(requested_skills)}: {summary_list}.",
            "matched_candidates": matched[:5],
            "suggestions": ["Compare top 2 candidates", "Show shortlisted candidates"],
        }

    # 6. Top / Best / Compare Candidates
    sorted_top = sorted(candidates, key=lambda c: c.get("match_score", 0), reverse=True)
    if any(k in q for k in ["top", "best", "highest", "compare", "recommend"]):
        top3 = sorted_top[:3]
        details = " | ".join(
            f"#{i+1} {c['full_name']} ({c['match_score']}% - {c['target_role']}, {c.get('experience_years', 0)} yrs)"
            for i, c in enumerate(top3)
        )
        return {
            "reply": f"Top ranked candidates by ATS match score: {details}.",
            "matched_candidates": top3,
            "suggestions": ["Show shortlisted candidates", "Who knows AWS and Docker?"],
        }

    # 7. Default Helpful Fallback
    top_cand = sorted_top[0]
    return {
        "reply": (
            f"I scanned {len(candidates)} candidate profiles. Top match right now is {top_cand['full_name']} "
            f"({top_cand['match_score']}%). Try asking by skill (e.g., 'Who knows Python and DynamoDB?'), "
            "by status ('Show interview candidates'), or by name."
        ),
        "matched_candidates": sorted_top[:3],
        "suggestions": ["Pipeline summary", "Who knows Python and AWS?", "Who are the top 3 candidates?"],
    }


# ---------------------------------------------------------------------------
# Web Page Routes (HTML Templates in templates/)
# ---------------------------------------------------------------------------
@app.route("/")
def dashboard_page():
    return render_template("index.html", active_page="dashboard")


@app.route("/upload")
def upload_page():
    return render_template("upload.html", active_page="upload")


@app.route("/candidates")
def candidates_page():
    return render_template("candidates.html", active_page="candidates")


@app.route("/chatbot")
def chatbot_page():
    return render_template("chatbot.html", active_page="chatbot")


@app.route("/aws-setup")
def aws_setup_page():
    return render_template("aws_setup.html", active_page="aws_setup")


# ---------------------------------------------------------------------------
# REST API Endpoints
# ---------------------------------------------------------------------------
@app.route("/health")
def health_check():
    """Lightweight health check endpoint for Amazon EC2 / Load Balancers."""
    return jsonify(
        {
            "status": "healthy",
            "service": "TalentPulse AI",
            "storage_mode": repo.get_mode(),
            "timestamp": utc_now_iso(),
        }
    )


@app.route("/api/dashboard")
def api_dashboard():
    candidates = repo.list_candidates()
    jobs = repo.list_jobs()

    total = len(candidates)
    avg_score = round(sum(c.get("match_score", 0) for c in candidates) / total, 1) if total else 0
    high_matches = sum(1 for c in candidates if c.get("match_score", 0) >= SNS_HIGH_SCORE_THRESHOLD)
    shortlisted = sum(
        1 for c in candidates if c.get("status") in ("Shortlisted", "Interview", "Hired")
    )

    status_counts = {st: 0 for st in VALID_STATUSES}
    skill_counter = Counter()
    for c in candidates:
        st = c.get("status", "New")
        status_counts[st] = status_counts.get(st, 0) + 1
        for skill in c.get("skills", []):
            skill_counter[skill] += 1

    top_skills = [{"skill": k, "count": v} for k, v in skill_counter.most_common(8)]

    return jsonify(
        {
            "storage_mode": repo.get_mode(),
            "aws_region": AWS_REGION,
            "kpis": {
                "total_candidates": total,
                "active_jobs": len(jobs),
                "avg_match_score": avg_score,
                "high_matches": high_matches,
                "shortlisted_or_beyond": shortlisted,
            },
            "status_breakdown": status_counts,
            "top_skills": top_skills,
            "recent_candidates": candidates[:6],
        }
    )


@app.route("/api/jobs", methods=["GET", "POST"])
def api_jobs():
    if request.method == "GET":
        return jsonify({"jobs": repo.list_jobs(), "storage_mode": repo.get_mode()})

    payload = request.get_json(silent=True) or {}
    title = (payload.get("title") or "").strip()
    if not title:
        return jsonify({"error": "Job title is required."}), 400

    req_skills = payload.get("required_skills", [])
    if isinstance(req_skills, str):
        req_skills = [s.strip() for s in req_skills.split(",") if s.strip()]

    pref_skills = payload.get("preferred_skills", [])
    if isinstance(pref_skills, str):
        pref_skills = [s.strip() for s in pref_skills.split(",") if s.strip()]

    job = repo.create_job(
        {
            "title": title,
            "department": payload.get("department", "Engineering"),
            "required_skills": req_skills,
            "preferred_skills": pref_skills,
            "min_experience": payload.get("min_experience", 1),
            "min_score_alert": payload.get("min_score_alert", SNS_HIGH_SCORE_THRESHOLD),
        }
    )
    return jsonify({"job": job, "message": "Job role created successfully."}), 201


@app.route("/api/resumes/analyze", methods=["POST"])
def api_analyze_resume():
    job_id = request.form.get("job_id") or (request.get_json(silent=True) or {}).get("job_id", "")
    jobs = repo.list_jobs()
    job_role = repo.get_job(job_id) if job_id else (jobs[0] if jobs else DEFAULT_JOB_ROLES[0])
    if not job_role:
        job_role = jobs[0] if jobs else DEFAULT_JOB_ROLES[0]

    raw_text = ""
    filename = "pasted_resume.txt"

    if "resume_file" in request.files and request.files["resume_file"].filename:
        uploaded = request.files["resume_file"]
        filename = uploaded.filename
        file_bytes = uploaded.read()
        raw_text = extract_text_from_upload(file_bytes, filename)
    else:
        payload = request.get_json(silent=True) or {}
        raw_text = (request.form.get("resume_text") or payload.get("resume_text") or "").strip()
        filename = request.form.get("filename") or payload.get("filename") or "pasted_resume.txt"

    if not raw_text or len(raw_text.strip()) < 20:
        return jsonify({"error": "Please upload a readable resume file or paste at least 20 characters of resume text."}), 400

    candidate = parse_and_score_resume(raw_text, filename, job_role)
    repo.save_candidate(candidate)

    # Record upload & parsing events in centralized CandidateHistory table
    repo.add_history_event(
        candidate_id=candidate["candidate_id"],
        event_type="UPLOADED",
        details=f"Resume '{filename}' uploaded (SHA-256 prefix: {candidate['file_hash'][:12]}).",
        actor="Recruiter Portal",
        new_status="New",
    )
    repo.add_history_event(
        candidate_id=candidate["candidate_id"],
        event_type="PARSED",
        details=f"Analyzed for '{job_role['title']}'. Match Score: {candidate['match_score']}%. Detected {len(candidate['skills'])} skills.",
        actor="ResumeIQ Analyzer",
        previous_status="New",
        new_status="New",
    )

    # Trigger Amazon SNS alert if candidate meets threshold
    threshold = int(job_role.get("min_score_alert", SNS_HIGH_SCORE_THRESHOLD))
    sns_result = {"sent": False, "simulated": False, "detail": "Score below alert threshold."}
    if candidate["match_score"] >= threshold:
        sns_subject = f"High-Match Candidate Alert: {candidate['full_name']} ({candidate['match_score']}%)"
        sns_message = (
            f"TalentPulse AI Screener Alert\n"
            f"Candidate: {candidate['full_name']} ({candidate['email']})\n"
            f"Role: {candidate['target_role']}\n"
            f"ATS Match Score: {candidate['match_score']}%\n"
            f"Top Skills: {', '.join(candidate['skills'][:8])}\n"
            f"Storage Mode: {repo.get_mode().upper()}"
        )
        sns_result = aws_manager.publish_sns_alert(sns_subject, sns_message)
        repo.add_history_event(
            candidate_id=candidate["candidate_id"],
            event_type="SNS_ALERT_SENT",
            details=f"SNS alert triggered for {candidate['match_score']}% score ({sns_result['detail']}).",
            actor="Amazon SNS",
        )

    return jsonify(
        {
            "candidate": candidate,
            "sns_alert": sns_result,
            "storage_mode": repo.get_mode(),
        }
    ), 201


@app.route("/api/candidates", methods=["GET"])
def api_list_candidates():
    status_filter = request.args.get("status", "")
    search_query = request.args.get("q", "")
    candidates = repo.list_candidates(status_filter=status_filter, search_query=search_query)
    return jsonify({"candidates": candidates, "storage_mode": repo.get_mode()})


@app.route("/api/candidates/<candidate_id>", methods=["GET", "DELETE"])
def api_candidate_detail(candidate_id):
    if request.method == "DELETE":
        deleted = repo.delete_candidate(candidate_id)
        if not deleted:
            return jsonify({"error": "Candidate not found."}), 404
        return jsonify({"message": "Candidate deleted."})

    cand = repo.get_candidate(candidate_id)
    if not cand:
        return jsonify({"error": "Candidate not found."}), 404
    history = repo.get_candidate_history(candidate_id)
    return jsonify({"candidate": cand, "history": history, "storage_mode": repo.get_mode()})


@app.route("/api/candidates/<candidate_id>/status", methods=["PATCH"])
def api_update_candidate_status(candidate_id):
    payload = request.get_json(silent=True) or {}
    new_status = payload.get("status", "").strip()
    note = (payload.get("note") or "").strip()

    if new_status not in VALID_STATUSES:
        return jsonify({"error": f"Invalid status. Must be one of: {', '.join(VALID_STATUSES)}"}), 400

    updated = repo.update_candidate_status(candidate_id, new_status, note)
    if not updated:
        return jsonify({"error": "Candidate not found."}), 404

    sns_result = None
    if new_status in ("Shortlisted", "Interview", "Hired"):
        sns_result = aws_manager.publish_sns_alert(
            subject=f"Candidate {new_status}: {updated['full_name']}",
            message=(
                f"Candidate {updated['full_name']} ({updated['email']}) was moved to '{new_status}' "
                f"for {updated['target_role']}. Note: {note or 'None'}"
            ),
        )
        repo.add_history_event(
            candidate_id=candidate_id,
            event_type="SNS_ALERT_SENT",
            details=f"Pipeline notification dispatched for '{new_status}' ({sns_result['detail']}).",
            actor="Amazon SNS",
        )

    return jsonify({"candidate": updated, "sns_alert": sns_result})


@app.route("/api/candidates/<candidate_id>/notes", methods=["POST"])
def api_add_candidate_note(candidate_id):
    cand = repo.get_candidate(candidate_id)
    if not cand:
        return jsonify({"error": "Candidate not found."}), 404

    payload = request.get_json(silent=True) or {}
    note = (payload.get("note") or "").strip()
    if not note:
        return jsonify({"error": "Note text cannot be empty."}), 400

    event = repo.add_history_event(
        candidate_id=candidate_id,
        event_type="NOTE_ADDED",
        details=note,
        actor=payload.get("actor", "Recruiter"),
    )
    return jsonify({"event": event}), 201


@app.route("/api/chat", methods=["POST"])
def api_chat():
    payload = request.get_json(silent=True) or {}
    query = (payload.get("query") or "").strip()
    session_id = (payload.get("session_id") or "sess_default").strip()

    if not query:
        return jsonify({"error": "Please enter a question for the recruiter assistant."}), 400

    result = answer_recruiter_query(query)
    matched_ids = [c["candidate_id"] for c in result.get("matched_candidates", [])]
    repo.save_chat_message(session_id, query, result["reply"], matched_ids)

    return jsonify({**result, "session_id": session_id, "storage_mode": repo.get_mode()})


@app.route("/api/chat/history", methods=["GET"])
def api_chat_history():
    session_id = request.args.get("session_id", "sess_default")
    return jsonify({"messages": repo.get_chat_history(session_id), "storage_mode": repo.get_mode()})


@app.route("/api/aws/status", methods=["GET"])
def api_aws_status():
    storage_mode = repo.refresh_mode()
    status = aws_manager.get_full_status()
    status["active_storage_mode"] = storage_mode
    status["configured_storage_mode"] = STORAGE_MODE
    return jsonify(status)


@app.route("/api/aws/test-sns", methods=["POST"])
def api_test_sns():
    payload = request.get_json(silent=True) or {}
    custom_msg = (payload.get("message") or "").strip() or (
        "Test alert from TalentPulse AI Recruiter Platform. Amazon SNS integration is operational."
    )
    result = aws_manager.publish_sns_alert(
        subject="TalentPulse AI - Test SNS Notification",
        message=custom_msg,
    )
    return jsonify(result)


# ---------------------------------------------------------------------------
# Entry Point (EC2 & Local Development Compatible)
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    port = int(os.getenv("PORT", "5000"))
    debug_mode = os.getenv("FLASK_DEBUG", "True").lower() == "true"
    app.run(host="0.0.0.0", port=port, debug=debug_mode)
