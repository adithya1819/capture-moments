# CaptureMoments Photography — Cloud Booking Platform Documentation

## 1. Project Overview

**CaptureMoments Photography** is a centralized, cloud-hosted web platform built with **Python Flask**, **HTML/CSS/JavaScript**, and **AWS Cloud Services (Amazon EC2, Amazon DynamoDB, Amazon SNS, and AWS IAM)**.

### Problem Statement
Manual photography booking workflows (spreadsheets, phone calls, and ad-hoc emails) lead to:
- **Scheduling conflicts** and accidental double-bookings for popular photographers.
- **Inefficient record management** across client details, session preferences, and photographer schedules.
- **Delayed communication** when bookings are submitted, confirmed, or cancelled.

### Solution Summary
- **Clients** can register, sign in, browse photographers by specialty, check real-time date/time-slot availability, book sessions online, and view or cancel their reservations.
- **Administrative Staff** have a dedicated portal (`/admin`) to review bookings, approve/complete/cancel reservations, add new photographers, manage daily time slots, and block unavailable dates.
- **Amazon DynamoDB** centralizes users, photographer schedules, and bookings with conflict checks before every reservation.
- **Amazon SNS** automatically dispatches email notifications whenever clients register, create bookings, cancel sessions, or when admins update reservation statuses.
- **AWS IAM** secures all AWS SDK (`boto3`) calls via an EC2 Instance Profile Role—no hardcoded AWS access keys in code.

---

## 2. System Architecture

```mermaid
flowchart LR
    Client["Client / Admin Browser"] -->|"HTTPS / HTTP :5000"| EC2["Amazon EC2 Instance (Flask + Gunicorn)"]
    EC2 -->|"IAM Instance Role (STS)"| IAM["AWS IAM Policy"]
    EC2 -->|"Boto3 DynamoDB Resource"| DDBUsers["DynamoDB: CaptureMoments_Users"]
    EC2 -->|"Boto3 DynamoDB Resource"| DDBPhotog["DynamoDB: CaptureMoments_Photographers"]
    EC2 -->|"Boto3 DynamoDB Resource"| DDBBookings["DynamoDB: CaptureMoments_Bookings"]
    EC2 -->|"Boto3 SNS Client: publish()"| SNS["Amazon SNS Topic"]
    SNS -->|"Automated Email Alerts"| Email["Staff & Subscriber Email Inboxes"]
```

---

## 3. Project Folder Structure

All frontend HTML files (including embedded CSS and JavaScript) reside inside `templates/`, and all Python backend code resides inside `app.py`. No `static/` folder is used.

```text
capturemoments/
├── app.py                     # Complete Flask backend, Boto3 DynamoDB/SNS integration, & auth
├── requirements.txt           # Python dependencies (Flask, Boto3, Werkzeug, Gunicorn, python-dotenv)
├── DOCUMENTATION.md           # Complete project & AWS deployment documentation
└── templates/
    ├── base.html              # Shared layout, navigation bar, embedded design CSS & mobile JS
    ├── index.html             # Landing page with featured photographers & studio workflow
    ├── photographers.html     # Photographer directory, filters & live availability modal
    ├── book.html              # Interactive conflict-free booking form & live price summary
    ├── login.html             # Client & Administrative Staff sign-in page
    ├── register.html          # Client registration page
    ├── my_bookings.html       # Client booking history & self-service cancellation
    └── admin_dashboard.html   # Admin portal: reservations, schedules, onboarding & AWS status
```

---

## 4. DynamoDB Database Design

The application uses **three dedicated Amazon DynamoDB tables** tailored for CaptureMoments Photography.

### Table 1: `CaptureMoments_Users`
Stores both client accounts and administrative staff accounts.
- **Partition Key:** `email` (`String`) — enables O(1) lookups during login and registration checks.
- **Sort Key:** None.
- **Attributes:**
  - `email` (String, Partition Key) — lowercase email address
  - `user_id` (String) — e.g., `USR-4F8A1C2D`
  - `full_name` (String)
  - `phone` (String)
  - `password_hash` (String) — salted PBKDF2 hash via Werkzeug
  - `role` (String) — `"client"` or `"admin"`
  - `created_at` (String) — UTC timestamp

### Table 2: `CaptureMoments_Photographers`
Stores photographer profiles, pricing, active status, daily available slots, and blocked dates.
- **Partition Key:** `photographer_id` (`String`) — e.g., `PG-001`.
- **Sort Key:** None.
- **Attributes:**
  - `photographer_id` (String, Partition Key)
  - `name` (String)
  - `specialty` (String) — e.g., `"Wedding & Engagement"`
  - `location` (String)
  - `experience_years` (Number)
  - `hourly_rate` (Number)
  - `rating` (String)
  - `bio` (String)
  - `available_slots` (List of Strings) — e.g., `["09:00 AM", "11:30 AM", "02:00 PM", "04:30 PM"]`
  - `unavailable_dates` (List of Strings) — blocked dates in `YYYY-MM-DD`, e.g., `["2026-12-25"]`
  - `is_active` (Boolean)
  - `accent_color` (String)
  - `initials` (String)

### Table 3: `CaptureMoments_Bookings`
Stores all client session reservations, pricing, and status tracking.
- **Partition Key:** `booking_id` (`String`) — e.g., `BK-91D4A2E0`.
- **Sort Key:** None.
- **Attributes:**
  - `booking_id` (String, Partition Key)
  - `client_email` (String)
  - `client_name` (String)
  - `client_phone` (String)
  - `photographer_id` (String)
  - `photographer_name` (String)
  - `session_type` (String)
  - `session_date` (String) — `YYYY-MM-DD`
  - `time_slot` (String) — e.g., `"11:30 AM"`
  - `duration_hours` (Number)
  - `location` (String)
  - `notes` (String)
  - `total_price` (Number)
  - `status` (String) — `"Pending"`, `"Confirmed"`, `"Completed"`, or `"Cancelled"`
  - `created_at` (String)
  - `updated_at` (String)

---

## 5. Manual AWS Console Setup Instructions

### Step 1: Create the 3 DynamoDB Tables in AWS Console

1. Sign in to the **AWS Management Console** and choose your target region (e.g., **US East (N. Virginia) `us-east-1`**).
2. Search for **DynamoDB** in the top search bar and open the DynamoDB Console.
3. Click **Tables** &rarr; **Create table**, and repeat the steps below for each of the 3 tables:

| # | Table Name | Partition Key | Key Type | Capacity Mode |
|---|---|---|---|---|
| 1 | `CaptureMoments_Users` | `email` | `String` | On-demand (recommended) or Provisioned Free Tier |
| 2 | `CaptureMoments_Photographers` | `photographer_id` | `String` | On-demand (recommended) or Provisioned Free Tier |
| 3 | `CaptureMoments_Bookings` | `booking_id` | `String` | On-demand (recommended) or Provisioned Free Tier |

4. Leave **Sort key** blank for all three tables.
5. Under **Table settings**, select **Default settings** (or **Customize settings** &rarr; **On-demand** capacity mode).
6. Click **Create table** and wait until each table status becomes **Active**.

> **How `app.py` connects to these tables:**
> In `app.py`, `boto3.resource("dynamodb", region_name=AWS_REGION)` binds to `DYNAMODB_USERS_TABLE`, `DYNAMODB_PHOTOGRAPHERS_TABLE`, and `DYNAMODB_BOOKINGS_TABLE`. On first startup, `seed_initial_data()` automatically seeds the default Admin account and 5 starter photographers if the tables are empty.

---

### Step 2: Create the Amazon SNS Topic & Email Subscription

1. Open **Amazon SNS** in the AWS Management Console (in the same region, e.g., `us-east-1`).
2. In the left sidebar, click **Topics** &rarr; **Create topic**.
3. Choose **Standard** as the Type.
4. Set **Name** to `CaptureMoments-Booking-Notifications` and **Display name** to `CaptureMoments`.
5. Click **Create topic** and copy the **Topic ARN** (example: `arn:aws:sns:us-east-1:123456789012:CaptureMoments-Booking-Notifications`).
6. On the topic page, click **Create subscription**:
   - **Protocol:** `Email`
   - **Endpoint:** Enter the studio/admin email address (e.g., `studio-alerts@yourdomain.com`).
7. Click **Create subscription**.
8. Open that email inbox and click **Confirm subscription** in the AWS confirmation email (status in SNS changes from *Pending confirmation* to *Confirmed*).

---

### Step 3: Create an AWS IAM Policy & EC2 Role

Using an **IAM Role attached to EC2** avoids storing static `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` credentials on your server.

1. Open **IAM** in the AWS Management Console.
2. Go to **Policies** &rarr; **Create policy** &rarr; select the **JSON** tab and paste (replace `REGION` and `ACCOUNT_ID` with your AWS region and 12-digit account ID):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "CaptureMomentsDynamoDBAccess",
      "Effect": "Allow",
      "Action": [
        "dynamodb:GetItem",
        "dynamodb:PutItem",
        "dynamodb:UpdateItem",
        "dynamodb:DeleteItem",
        "dynamodb:Scan",
        "dynamodb:Query",
        "dynamodb:DescribeTable"
      ],
      "Resource": [
        "arn:aws:dynamodb:REGION:ACCOUNT_ID:table/CaptureMoments_Users",
        "arn:aws:dynamodb:REGION:ACCOUNT_ID:table/CaptureMoments_Photographers",
        "arn:aws:dynamodb:REGION:ACCOUNT_ID:table/CaptureMoments_Bookings"
      ]
    },
    {
      "Sid": "CaptureMomentsSNSAccess",
      "Effect": "Allow",
      "Action": [
        "sns:Publish",
        "sns:GetTopicAttributes"
      ],
      "Resource": "arn:aws:sns:REGION:ACCOUNT_ID:CaptureMoments-Booking-Notifications"
    },
    {
      "Sid": "CallerIdentityCheck",
      "Effect": "Allow",
      "Action": "sts:GetCallerIdentity",
      "Resource": "*"
    }
  ]
}
```

3. Name the policy `CaptureMomentsAppPolicy` and click **Create policy**.
4. Go to **Roles** &rarr; **Create role**:
   - **Trusted entity type:** `AWS service`
   - **Use case:** `EC2`
   - Click **Next**, attach `CaptureMomentsAppPolicy`, name the role `CaptureMomentsEC2Role`, and click **Create role**.

---

### Step 4: Launch & Deploy on Amazon EC2

1. Open **EC2** in the AWS Console &rarr; **Launch instance**:
   - **Name:** `capturemoments-web`
   - **AMI:** Ubuntu Server 24.04 LTS (or Amazon Linux 2023)
   - **Instance type:** `t2.micro` / `t3.micro` (Free Tier eligible)
   - **Key pair:** Create or select your `.pem` SSH key
   - **Network settings (Security Group Inbound Rules):**
     - `SSH (22)` from Your IP
     - `Custom TCP (5000)` from `0.0.0.0/0` (or `HTTP (80)` if using Nginx reverse proxy)
   - **Advanced details &rarr; IAM instance profile:** Select `CaptureMomentsEC2Role`
2. Launch the instance and connect via SSH:
   ```bash
   ssh -i /path/to/your-key.pem ubuntu@<EC2-PUBLIC-IP>
   ```
3. Install Python and set up the application directory:
   ```bash
   sudo apt update && sudo apt install -y python3 python3-pip python3-venv
   mkdir -p ~/capturemoments/templates
   cd ~/capturemoments
   ```
4. Upload `app.py`, `requirements.txt`, and the `templates/` folder (using `scp` or `git clone`).
5. Create a virtual environment and install packages:
   ```bash
   python3 -m venv venv
   source venv/bin/activate
   pip install -r requirements.txt
   ```
6. Configure environment variables (replace placeholders with your values):
   ```bash
   export AWS_REGION="us-east-1"
   export SNS_TOPIC_ARN="arn:aws:sns:us-east-1:123456789012:CaptureMoments-Booking-Notifications"
   export FLASK_SECRET_KEY="replace-with-a-long-random-secret-string"
   export ADMIN_EMAIL="admin@capturemoments.com"
   export ADMIN_PASSWORD="StrongAdminPassword123!"
   export USE_LOCAL_STORAGE="false"
   ```
7. Run the app with **Gunicorn** (production WSGI server):
   ```bash
   gunicorn --bind 0.0.0.0:5000 --workers 3 app:app
   ```
8. Open `http://<EC2-PUBLIC-IP>:5000` in your browser!

#### Optional: Keep Running in Background with `systemd`
Create `/etc/systemd/system/capturemoments.service`:
```ini
[Unit]
Description=CaptureMoments Photography Flask App
After=network.target

[Service]
User=ubuntu
WorkingDirectory=/home/ubuntu/capturemoments
Environment="AWS_REGION=us-east-1"
Environment="SNS_TOPIC_ARN=arn:aws:sns:us-east-1:123456789012:CaptureMoments-Booking-Notifications"
Environment="FLASK_SECRET_KEY=replace-with-a-long-random-secret-string"
Environment="USE_LOCAL_STORAGE=false"
ExecStart=/home/ubuntu/capturemoments/venv/bin/gunicorn --bind 0.0.0.0:5000 --workers 3 app:app
Restart=always

[Install]
WantedBy=multi-user.target
```
Enable and start:
```bash
sudo systemctl daemon-reload
sudo systemctl enable capturemoments
sudo systemctl start capturemoments
sudo systemctl status capturemoments
```

---

## 6. Local Offline Demo Testing (Optional)

Before provisioning AWS resources, you can preview the full website locally using the built-in in-memory storage mode:

```bash
pip install -r requirements.txt
# Linux/macOS:
export USE_LOCAL_STORAGE=true
python app.py

# Windows PowerShell:
$env:USE_LOCAL_STORAGE="true"
python app.py
```

Default Administrative Staff Login:
- **Email:** `admin@capturemoments.com`
- **Password:** `Admin@1234`

---

## 7. Application Routes & API Endpoints

| Route | Method(s) | Access | Purpose |
|---|---|---|---|
| `/` | `GET` | Public | Home page showcasing featured photographers |
| `/photographers` | `GET` | Public | Browse/filter photographers & check live date slots |
| `/api/availability` | `GET` | Public | JSON endpoint (`?photographer_id=...&date=YYYY-MM-DD`) |
| `/register` | `GET, POST` | Public | Client registration + SNS welcome/alert notification |
| `/login` | `GET, POST` | Public | Client and Admin authentication |
| `/logout` | `GET` | Authenticated | End user session |
| `/book` / `/book/<photographer_id>` | `GET, POST` | Client / Admin | Create conflict-free booking + SNS notification |
| `/my-bookings` | `GET` | Client / Admin | View personal bookings |
| `/my-bookings/<booking_id>/cancel` | `POST` | Owner / Admin | Cancel booking, reopen slot, trigger SNS alert |
| `/admin` | `GET` | Admin Only | Admin staff dashboard & AWS health diagnostics |
| `/admin/bookings/<booking_id>/status` | `POST` | Admin Only | Update status (`Confirmed`/`Completed`/`Cancelled`) + SNS |
| `/admin/photographers/add` | `POST` | Admin Only | Add a new photographer profile |
| `/admin/photographers/<id>/schedule` | `POST` | Admin Only | Edit time slots, blocked dates, rate, and active flag |
| `/admin/sns/test` | `POST` | Admin Only | Trigger a test SNS email from the Admin Portal |
| `/health` | `GET` | Public | Health check JSON endpoint for EC2 / Load Balancer |
