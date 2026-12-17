"""
CaptureMoments Photography - Flask Booking Platform with AWS Integration
Integrates Amazon DynamoDB, Amazon SNS, AWS IAM (via EC2 Instance Role / Boto3),
and supports deployment on Amazon EC2.
"""

from datetime import date, datetime, timezone
from decimal import Decimal
from functools import wraps
import logging
import os
import uuid

import boto3
from boto3.dynamodb.conditions import Attr
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError
from flask import (
    Flask,
    flash,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

# ---------------------------------------------------------------------------
# Application & AWS Configuration
# ---------------------------------------------------------------------------

app = Flask(__name__)
app.secret_key = os.getenv(
    "FLASK_SECRET_KEY", "capturemoments-dev-secret-key-change-in-production"
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("capturemoments")

AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
DYNAMODB_USERS_TABLE = os.getenv("DYNAMODB_USERS_TABLE", "CaptureMoments_Users")
DYNAMODB_PHOTOGRAPHERS_TABLE = os.getenv(
    "DYNAMODB_PHOTOGRAPHERS_TABLE", "CaptureMoments_Photographers"
)
DYNAMODB_BOOKINGS_TABLE = os.getenv(
    "DYNAMODB_BOOKINGS_TABLE", "CaptureMoments_Bookings"
)
SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "").strip()

DEFAULT_ADMIN_EMAIL = os.getenv("ADMIN_EMAIL", "admin@capturemoments.com").lower()
DEFAULT_ADMIN_PASSWORD = os.getenv("ADMIN_PASSWORD", "Admin@1234")

# Optional local-memory fallback for offline UI testing before AWS setup.
# Keep "false" (default) on Amazon EC2 to use real DynamoDB and SNS.
USE_LOCAL_STORAGE = os.getenv("USE_LOCAL_STORAGE", "false").lower() == "true"

DEFAULT_TIME_SLOTS = [
    "09:00 AM",
    "11:30 AM",
    "02:00 PM",
    "04:30 PM",
    "06:30 PM",
]

SESSION_TYPES = [
    "Wedding & Engagement",
    "Portrait & Headshots",
    "Family & Lifestyle",
    "Corporate & Events",
    "Maternity & Newborn",
    "Editorial & Fashion",
]

# ---------------------------------------------------------------------------
# Local In-Memory Store (Used ONLY when USE_LOCAL_STORAGE=true)
# ---------------------------------------------------------------------------

_LOCAL_DB = {
    "users": {},
    "photographers": {},
    "bookings": {},
}

# ---------------------------------------------------------------------------
# AWS Boto3 Clients (Uses EC2 IAM Role or standard AWS credential chain)
# ---------------------------------------------------------------------------

dynamodb_resource = None
sns_client = None
sts_client = None

if not USE_LOCAL_STORAGE:
    try:
        dynamodb_resource = boto3.resource("dynamodb", region_name=AWS_REGION)
        sns_client = boto3.client("sns", region_name=AWS_REGION)
        sts_client = boto3.client("sts", region_name=AWS_REGION)
    except Exception as exc:
        logger.warning("Failed to initialize Boto3 clients: %s", exc)


def get_table(table_name):
    """Return a Boto3 DynamoDB Table object."""
    if dynamodb_resource is None:
        raise RuntimeError("DynamoDB resource is not initialized.")
    return dynamodb_resource.Table(table_name)


# ---------------------------------------------------------------------------
# Utility Helpers
# ---------------------------------------------------------------------------


def convert_decimals(obj):
    """Recursively convert DynamoDB Decimal values to int or float for JSON/Jinja."""
    if isinstance(obj, list):
        return [convert_decimals(item) for item in obj]
    if isinstance(obj, dict):
        return {k: convert_decimals(v) for k, v in obj.items()}
    if isinstance(obj, Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    return obj


def to_dynamodb_number(value):
    """Convert numeric Python values cleanly for DynamoDB storage."""
    if isinstance(value, Decimal):
        return value
    return Decimal(str(value))


def utc_now_iso():
    """Return current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def scan_all_items(table_name, filter_expression=None):
    """Scan all pages of a DynamoDB table safely."""
    table = get_table(table_name)
    kwargs = {}
    if filter_expression is not None:
        kwargs["FilterExpression"] = filter_expression

    items = []
    response = table.scan(**kwargs)
    items.extend(response.get("Items", []))
    while "LastEvaluatedKey" in response:
        kwargs["ExclusiveStartKey"] = response["LastEvaluatedKey"]
        response = table.scan(**kwargs)
        items.extend(response.get("Items", []))
    return convert_decimals(items)


# ---------------------------------------------------------------------------
# Data Access Layer (DynamoDB + Optional Local Mode)
# ---------------------------------------------------------------------------


def get_user_by_email(email):
    """Fetch a user record by email (Partition Key)."""
    email = email.strip().lower()
    if USE_LOCAL_STORAGE:
        return _LOCAL_DB["users"].get(email)

    table = get_table(DYNAMODB_USERS_TABLE)
    response = table.get_item(Key={"email": email})
    item = response.get("Item")
    return convert_decimals(item) if item else None


def save_user(user_data):
    """Create or update a user record in DynamoDB."""
    email = user_data["email"].strip().lower()
    user_data["email"] = email
    if USE_LOCAL_STORAGE:
        _LOCAL_DB["users"][email] = dict(user_data)
        return

    table = get_table(DYNAMODB_USERS_TABLE)
    table.put_item(Item=user_data)


def get_all_photographers(active_only=False):
    """Fetch all photographers, optionally filtering to active profiles."""
    if USE_LOCAL_STORAGE:
        items = list(_LOCAL_DB["photographers"].values())
        if active_only:
            items = [p for p in items if p.get("is_active", True)]
        return sorted(items, key=lambda x: x.get("photographer_id", ""))

    filter_expr = Attr("is_active").eq(True) if active_only else None
    items = scan_all_items(DYNAMODB_PHOTOGRAPHERS_TABLE, filter_expr)
    return sorted(items, key=lambda x: x.get("photographer_id", ""))


def get_photographer_by_id(photographer_id):
    """Fetch a single photographer by photographer_id (Partition Key)."""
    if USE_LOCAL_STORAGE:
        return _LOCAL_DB["photographers"].get(photographer_id)

    table = get_table(DYNAMODB_PHOTOGRAPHERS_TABLE)
    response = table.get_item(Key={"photographer_id": photographer_id})
    item = response.get("Item")
    return convert_decimals(item) if item else None


def save_photographer(photographer_data):
    """Create or update a photographer record."""
    item = dict(photographer_data)
    if USE_LOCAL_STORAGE:
        _LOCAL_DB["photographers"][item["photographer_id"]] = item
        return

    dynamo_item = dict(item)
    dynamo_item["hourly_rate"] = to_dynamodb_number(item["hourly_rate"])
    dynamo_item["experience_years"] = to_dynamodb_number(item["experience_years"])
    dynamo_item["rating"] = str(item.get("rating", "4.9"))
    table = get_table(DYNAMODB_PHOTOGRAPHERS_TABLE)
    table.put_item(Item=dynamo_item)


def get_all_bookings():
    """Fetch all bookings sorted newest first."""
    if USE_LOCAL_STORAGE:
        items = list(_LOCAL_DB["bookings"].values())
    else:
        items = scan_all_items(DYNAMODB_BOOKINGS_TABLE)
    return sorted(items, key=lambda x: x.get("created_at", ""), reverse=True)


def get_bookings_by_client(client_email):
    """Fetch bookings belonging to a specific client."""
    email = client_email.strip().lower()
    if USE_LOCAL_STORAGE:
        items = [
            b
            for b in _LOCAL_DB["bookings"].values()
            if b.get("client_email", "").lower() == email
        ]
    else:
        items = scan_all_items(
            DYNAMODB_BOOKINGS_TABLE, Attr("client_email").eq(email)
        )
    return sorted(items, key=lambda x: x.get("session_date", ""), reverse=True)


def get_booking_by_id(booking_id):
    """Fetch a single booking by booking_id (Partition Key)."""
    if USE_LOCAL_STORAGE:
        return _LOCAL_DB["bookings"].get(booking_id)

    table = get_table(DYNAMODB_BOOKINGS_TABLE)
    response = table.get_item(Key={"booking_id": booking_id})
    item = response.get("Item")
    return convert_decimals(item) if item else None


def get_active_bookings_for_photographer_date(photographer_id, session_date):
    """Fetch non-cancelled bookings for a photographer on a given date."""
    if USE_LOCAL_STORAGE:
        return [
            b
            for b in _LOCAL_DB["bookings"].values()
            if b.get("photographer_id") == photographer_id
            and b.get("session_date") == session_date
            and b.get("status") != "Cancelled"
        ]

    filter_expr = (
        Attr("photographer_id").eq(photographer_id)
        & Attr("session_date").eq(session_date)
        & Attr("status").ne("Cancelled")
    )
    return scan_all_items(DYNAMODB_BOOKINGS_TABLE, filter_expr)


def save_booking(booking_data):
    """Create or update a booking record."""
    item = dict(booking_data)
    if USE_LOCAL_STORAGE:
        _LOCAL_DB["bookings"][item["booking_id"]] = item
        return

    dynamo_item = dict(item)
    dynamo_item["duration_hours"] = to_dynamodb_number(item["duration_hours"])
    dynamo_item["total_price"] = to_dynamodb_number(item["total_price"])
    table = get_table(DYNAMODB_BOOKINGS_TABLE)
    table.put_item(Item=dynamo_item)


def update_booking_status_db(booking_id, new_status):
    """Update a booking's status field cleanly."""
    if USE_LOCAL_STORAGE:
        if booking_id in _LOCAL_DB["bookings"]:
            _LOCAL_DB["bookings"][booking_id]["status"] = new_status
            _LOCAL_DB["bookings"][booking_id]["updated_at"] = utc_now_iso()
        return

    table = get_table(DYNAMODB_BOOKINGS_TABLE)
    table.update_item(
        Key={"booking_id": booking_id},
        UpdateExpression="SET #st = :status, updated_at = :updated",
        ExpressionAttributeNames={"#st": "status"},
        ExpressionAttributeValues={
            ":status": new_status,
            ":updated": utc_now_iso(),
        },
    )


# ---------------------------------------------------------------------------
# Amazon SNS Notification Helper
# ---------------------------------------------------------------------------


def send_sns_notification(subject, message, event_type="BookingEvent"):
    """
    Publish an automated email notification to the configured Amazon SNS topic.
    Returns (success: bool, detail: str).
    """
    safe_subject = f"[CaptureMoments] {subject}"[:100]

    if USE_LOCAL_STORAGE:
        logger.info("LOCAL SNS SIMULATION | %s | %s", safe_subject, message)
        return True, "Simulated locally (USE_LOCAL_STORAGE=true)."

    if not SNS_TOPIC_ARN:
        logger.info("SNS_TOPIC_ARN not set; skipping notification: %s", safe_subject)
        return False, "SNS_TOPIC_ARN is not configured."

    if sns_client is None:
        return False, "SNS client is not initialized."

    try:
        response = sns_client.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=safe_subject,
            Message=message,
            MessageAttributes={
                "event_type": {
                    "DataType": "String",
                    "StringValue": event_type,
                }
            },
        )
        msg_id = response.get("MessageId", "")
        logger.info("SNS notification sent (MessageId=%s)", msg_id)
        return True, f"Sent (MessageId: {msg_id})"
    except (ClientError, NoCredentialsError, BotoCoreError) as exc:
        logger.error("Failed to publish SNS notification: %s", exc)
        return False, str(exc)


# ---------------------------------------------------------------------------
# Initial Data Seeding (Runs safely on startup)
# ---------------------------------------------------------------------------

INITIAL_PHOTOGRAPHERS = [
    {
        "photographer_id": "PG-001",
        "name": "Elena Vance",
        "specialty": "Wedding & Engagement",
        "location": "New York, NY",
        "experience_years": 9,
        "hourly_rate": 240,
        "rating": "4.9",
        "bio": "Editorial wedding and engagement photographer known for natural golden-hour storytelling and candid emotion.",
        "available_slots": ["09:00 AM", "11:30 AM", "02:00 PM", "04:30 PM"],
        "unavailable_dates": [],
        "is_active": True,
        "accent_color": "#b47b44",
        "initials": "EV",
    },
    {
        "photographer_id": "PG-002",
        "name": "Marcus Sterling",
        "specialty": "Portrait & Headshots",
        "location": "Austin, TX",
        "experience_years": 7,
        "hourly_rate": 175,
        "rating": "4.8",
        "bio": "Studio and natural-light portrait specialist crafting timeless executive headshots, actor portfolios, and creative portraits.",
        "available_slots": ["09:00 AM", "11:30 AM", "02:00 PM", "04:30 PM", "06:30 PM"],
        "unavailable_dates": [],
        "is_active": True,
        "accent_color": "#4f6d7a",
        "initials": "MS",
    },
    {
        "photographer_id": "PG-003",
        "name": "Aria Lin",
        "specialty": "Family & Lifestyle",
        "location": "Seattle, WA",
        "experience_years": 6,
        "hourly_rate": 160,
        "rating": "5.0",
        "bio": "Warm, relaxed outdoor and in-home sessions designed to capture genuine family connections without stiff posing.",
        "available_slots": ["09:00 AM", "11:30 AM", "02:00 PM", "04:30 PM"],
        "unavailable_dates": [],
        "is_active": True,
        "accent_color": "#6b7b5c",
        "initials": "AL",
    },
    {
        "photographer_id": "PG-004",
        "name": "Julian Brooks",
        "specialty": "Corporate & Events",
        "location": "Chicago, IL",
        "experience_years": 11,
        "hourly_rate": 210,
        "rating": "4.9",
        "bio": "Fast-turnaround conference, gala, and brand launch coverage with crisp architectural framing and dynamic event energy.",
        "available_slots": ["09:00 AM", "11:30 AM", "02:00 PM", "06:30 PM"],
        "unavailable_dates": [],
        "is_active": True,
        "accent_color": "#7a5165",
        "initials": "JB",
    },
    {
        "photographer_id": "PG-005",
        "name": "Nadia Kapoor",
        "specialty": "Maternity & Newborn",
        "location": "San Francisco, CA",
        "experience_years": 8,
        "hourly_rate": 195,
        "rating": "4.9",
        "bio": "Gentle, softly lit maternity and newborn photography focused on comfort, calm pacing, and heirloom prints.",
        "available_slots": ["09:00 AM", "11:30 AM", "02:00 PM"],
        "unavailable_dates": [],
        "is_active": True,
        "accent_color": "#9c6b5a",
        "initials": "NK",
    },
]


def seed_initial_data():
    """Populate default admin user and starter photographers if tables are empty."""
    try:
        existing_admin = get_user_by_email(DEFAULT_ADMIN_EMAIL)
        if not existing_admin:
            save_user(
                {
                    "user_id": f"USR-{uuid.uuid4().hex[:8].upper()}",
                    "full_name": "CaptureMoments Admin",
                    "email": DEFAULT_ADMIN_EMAIL,
                    "phone": "+1-555-0100",
                    "password_hash": generate_password_hash(DEFAULT_ADMIN_PASSWORD),
                    "role": "admin",
                    "created_at": utc_now_iso(),
                }
            )
            logger.info("Seeded default admin account (%s).", DEFAULT_ADMIN_EMAIL)

        existing_photographers = get_all_photographers(active_only=False)
        if not existing_photographers:
            for photographer in INITIAL_PHOTOGRAPHERS:
                save_photographer(photographer)
            logger.info("Seeded %d starter photographers.", len(INITIAL_PHOTOGRAPHERS))
    except (ClientError, NoCredentialsError, BotoCoreError, RuntimeError) as exc:
        logger.warning(
            "Skipping automatic seeding (AWS tables/credentials not ready yet): %s",
            exc,
        )


# ---------------------------------------------------------------------------
# Availability & Conflict Checking
# ---------------------------------------------------------------------------


def check_slot_availability(photographer_id, session_date):
    """
    Evaluate real-time availability for a photographer on a specific YYYY-MM-DD date.
    Prevents scheduling conflicts with existing active bookings and blocked dates.
    """
    photographer = get_photographer_by_id(photographer_id)
    if not photographer:
        return {
            "valid": False,
            "date_blocked": True,
            "block_reason": "Photographer not found.",
            "slots": [],
        }

    if not photographer.get("is_active", True):
        return {
            "valid": False,
            "date_blocked": True,
            "block_reason": "This photographer is currently unavailable for new bookings.",
            "slots": [],
        }

    try:
        parsed_date = datetime.strptime(session_date, "%Y-%m-%d").date()
    except ValueError:
        return {
            "valid": False,
            "date_blocked": True,
            "block_reason": "Invalid date format. Please use YYYY-MM-DD.",
            "slots": [],
        }

    if parsed_date < date.today():
        return {
            "valid": False,
            "date_blocked": True,
            "block_reason": "Cannot schedule sessions for past dates.",
            "slots": [],
        }

    unavailable_dates = photographer.get("unavailable_dates", []) or []
    if session_date in unavailable_dates:
        return {
            "valid": True,
            "date_blocked": True,
            "block_reason": f"{photographer['name']} has blocked {session_date} as unavailable.",
            "slots": [],
        }

    active_bookings = get_active_bookings_for_photographer_date(
        photographer_id, session_date
    )
    booked_slots = {b.get("time_slot") for b in active_bookings}

    configured_slots = photographer.get("available_slots", DEFAULT_TIME_SLOTS) or []
    slot_statuses = []
    for slot in configured_slots:
        is_booked = slot in booked_slots
        slot_statuses.append(
            {
                "slot": slot,
                "available": not is_booked,
                "reason": "Already booked" if is_booked else "Available",
            }
        )

    return {
        "valid": True,
        "date_blocked": False,
        "block_reason": "",
        "slots": slot_statuses,
    }


# ---------------------------------------------------------------------------
# Auth Decorators & Template Context
# ---------------------------------------------------------------------------


def login_required(view_func):
    """Require an authenticated client or admin session."""

    @wraps(view_func)
    def wrapped(*args, **kwargs):
        if "user_email" not in session:
            flash("Please sign in to access that page.", "warning")
            return redirect(url_for("login", next=request.path))
        return view_func(*args, **kwargs)

    return wrapped


def admin_required(view_func):
    """Require an authenticated administrative staff session."""

    @wraps(view_func)
    def wrapped(*args, **kwargs):
        if "user_email" not in session:
            flash("Please sign in with an admin account.", "warning")
            return redirect(url_for("login", next=request.path))
        if session.get("user_role") != "admin":
            flash("Administrator access is required for that portal.", "danger")
            return redirect(url_for("index"))
        return view_func(*args, **kwargs)

    return wrapped


@app.context_processor
def inject_global_context():
    """Expose current user session info and constants to all Jinja templates."""
    return {
        "current_user": {
            "email": session.get("user_email"),
            "name": session.get("user_name"),
            "role": session.get("user_role"),
            "is_authenticated": "user_email" in session,
            "is_admin": session.get("user_role") == "admin",
        },
        "today_iso": date.today().isoformat(),
        "session_types": SESSION_TYPES,
        "default_slots": DEFAULT_TIME_SLOTS,
        "local_mode": USE_LOCAL_STORAGE,
    }


# ---------------------------------------------------------------------------
# Public & Client Routes
# ---------------------------------------------------------------------------


@app.route("/")
def index():
    """Home page showcasing CaptureMoments Photography and featured talent."""
    photographers = []
    aws_warning = None
    try:
        photographers = get_all_photographers(active_only=True)
    except (ClientError, NoCredentialsError, BotoCoreError, RuntimeError) as exc:
        logger.error("Error loading photographers on home page: %s", exc)
        aws_warning = (
            "AWS DynamoDB tables are not connected yet. See DOCUMENTATION.md "
            "or set USE_LOCAL_STORAGE=true for offline testing."
        )

    return render_template(
        "index.html",
        photographers=photographers[:3],
        total_photographers=len(photographers),
        aws_warning=aws_warning,
    )


@app.route("/photographers")
def photographers_list():
    """Browse all photographers with search and specialty filter."""
    search_query = request.args.get("q", "").strip().lower()
    specialty_filter = request.args.get("specialty", "").strip()

    photographers = []
    aws_warning = None
    try:
        photographers = get_all_photographers(active_only=True)
    except (ClientError, NoCredentialsError, BotoCoreError, RuntimeError) as exc:
        logger.error("Error loading photographers: %s", exc)
        aws_warning = str(exc)

    filtered = []
    for p in photographers:
        if specialty_filter and p.get("specialty") != specialty_filter:
            continue
        if search_query:
            haystack = (
                f"{p.get('name', '')} {p.get('specialty', '')} "
                f"{p.get('location', '')} {p.get('bio', '')}"
            ).lower()
            if search_query not in haystack:
                continue
        filtered.append(p)

    return render_template(
        "photographers.html",
        photographers=filtered,
        search_query=request.args.get("q", ""),
        specialty_filter=specialty_filter,
        aws_warning=aws_warning,
    )


@app.route("/api/availability")
def api_availability():
    """Return JSON slot availability for a photographer and date."""
    photographer_id = request.args.get("photographer_id", "").strip()
    session_date = request.args.get("date", "").strip()

    if not photographer_id or not session_date:
        return jsonify(
            {
                "valid": False,
                "date_blocked": True,
                "block_reason": "Please select both a photographer and a date.",
                "slots": [],
            }
        ), 400

    try:
        result = check_slot_availability(photographer_id, session_date)
        return jsonify(result)
    except (ClientError, NoCredentialsError, BotoCoreError, RuntimeError) as exc:
        logger.error("Availability check error: %s", exc)
        return jsonify(
            {
                "valid": False,
                "date_blocked": True,
                "block_reason": f"Database connection error: {exc}",
                "slots": [],
            }
        ), 500


@app.route("/book", methods=["GET", "POST"])
@app.route("/book/<photographer_id>", methods=["GET", "POST"])
@login_required
def book_session(photographer_id=None):
    """Render booking form and create conflict-free photography reservations."""
    try:
        photographers = get_all_photographers(active_only=True)
    except (ClientError, NoCredentialsError, BotoCoreError, RuntimeError) as exc:
        flash(f"Unable to reach DynamoDB: {exc}", "danger")
        return redirect(url_for("index"))

    selected_id = (
        request.form.get("photographer_id")
        or photographer_id
        or request.args.get("photographer_id")
        or (photographers[0]["photographer_id"] if photographers else "")
    )
    selected_date = (
        request.form.get("session_date")
        or request.args.get("date")
        or date.today().isoformat()
    )

    if request.method == "POST":
        session_date = request.form.get("session_date", "").strip()
        time_slot = request.form.get("time_slot", "").strip()
        session_type = request.form.get("session_type", "").strip()
        location = request.form.get("location", "").strip()
        notes = request.form.get("notes", "").strip()

        try:
            duration_hours = int(request.form.get("duration_hours", "2"))
            if duration_hours < 1 or duration_hours > 8:
                duration_hours = 2
        except ValueError:
            duration_hours = 2

        photographer = get_photographer_by_id(selected_id)
        if not photographer:
            flash("Selected photographer was not found.", "danger")
            return redirect(url_for("book_session"))

        availability = check_slot_availability(selected_id, session_date)
        if not availability["valid"] or availability["date_blocked"]:
            flash(
                availability.get("block_reason") or "Selected date is unavailable.",
                "danger",
            )
            return render_template(
                "book.html",
                photographers=photographers,
                selected_id=selected_id,
                selected_date=session_date,
                availability=availability,
            )

        slot_match = next(
            (s for s in availability["slots"] if s["slot"] == time_slot), None
        )
        if not slot_match or not slot_match["available"]:
            flash(
                f"Scheduling conflict detected: {time_slot} on {session_date} is no longer available. Please choose another slot.",
                "danger",
            )
            return render_template(
                "book.html",
                photographers=photographers,
                selected_id=selected_id,
                selected_date=session_date,
                availability=availability,
            )

        user_record = get_user_by_email(session["user_email"]) or {}
        hourly_rate = int(photographer.get("hourly_rate", 150))
        total_price = hourly_rate * duration_hours
        booking_id = f"BK-{uuid.uuid4().hex[:8].upper()}"

        booking_item = {
            "booking_id": booking_id,
            "client_email": session["user_email"],
            "client_name": session.get("user_name", "Client"),
            "client_phone": user_record.get("phone", ""),
            "photographer_id": photographer["photographer_id"],
            "photographer_name": photographer["name"],
            "session_type": session_type or photographer.get("specialty", "Photography Session"),
            "session_date": session_date,
            "time_slot": time_slot,
            "duration_hours": duration_hours,
            "location": location or photographer.get("location", "Studio"),
            "notes": notes,
            "total_price": total_price,
            "status": "Pending",
            "created_at": utc_now_iso(),
            "updated_at": utc_now_iso(),
        }

        try:
            save_booking(booking_item)
        except (ClientError, NoCredentialsError, BotoCoreError, RuntimeError) as exc:
            flash(f"Failed to save booking to DynamoDB: {exc}", "danger")
            return redirect(url_for("book_session", photographer_id=selected_id))

        sns_message = (
            f"New Photography Session Booking Received!\n\n"
            f"Booking ID: {booking_id}\n"
            f"Status: Pending Confirmation\n"
            f"Client: {booking_item['client_name']} ({booking_item['client_email']})\n"
            f"Photographer: {booking_item['photographer_name']} ({booking_item['photographer_id']})\n"
            f"Session Type: {booking_item['session_type']}\n"
            f"Date & Time: {booking_item['session_date']} at {booking_item['time_slot']}\n"
            f"Duration: {duration_hours} hour(s)\n"
            f"Location: {booking_item['location']}\n"
            f"Estimated Total: ${total_price}\n"
            f"Notes: {notes or 'None'}\n"
        )
        sns_ok, sns_detail = send_sns_notification(
            f"New Booking {booking_id} - {photographer['name']}",
            sns_message,
            event_type="BookingCreated",
        )

        if sns_ok:
            flash(
                f"Booking {booking_id} created! Automated SNS notification dispatched.",
                "success",
            )
        else:
            flash(
                f"Booking {booking_id} saved to DynamoDB! (SNS note: {sns_detail})",
                "success",
            )
        return redirect(url_for("my_bookings"))

    availability = (
        check_slot_availability(selected_id, selected_date)
        if selected_id
        else {"valid": False, "date_blocked": False, "block_reason": "", "slots": []}
    )
    return render_template(
        "book.html",
        photographers=photographers,
        selected_id=selected_id,
        selected_date=selected_date,
        availability=availability,
    )


@app.route("/my-bookings")
@login_required
def my_bookings():
    """Display all reservations belonging to the signed-in client."""
    bookings = []
    try:
        bookings = get_bookings_by_client(session["user_email"])
    except (ClientError, NoCredentialsError, BotoCoreError, RuntimeError) as exc:
        flash(f"Could not load your bookings: {exc}", "danger")

    return render_template("my_bookings.html", bookings=bookings)


@app.route("/my-bookings/<booking_id>/cancel", methods=["POST"])
@login_required
def cancel_my_booking(booking_id):
    """Allow a client to cancel their own pending/confirmed booking."""
    booking = get_booking_by_id(booking_id)
    if not booking:
        flash("Booking not found.", "danger")
        return redirect(url_for("my_bookings"))

    if (
        booking.get("client_email", "").lower() != session["user_email"].lower()
        and session.get("user_role") != "admin"
    ):
        flash("You do not have permission to cancel this booking.", "danger")
        return redirect(url_for("my_bookings"))

    if booking.get("status") in ("Cancelled", "Completed"):
        flash(f"Booking {booking_id} is already {booking['status']}.", "warning")
        return redirect(url_for("my_bookings"))

    update_booking_status_db(booking_id, "Cancelled")
    send_sns_notification(
        f"Booking Cancelled - {booking_id}",
        (
            f"A client has cancelled their photography session.\n\n"
            f"Booking ID: {booking_id}\n"
            f"Client: {booking.get('client_name')} ({booking.get('client_email')})\n"
            f"Photographer: {booking.get('photographer_name')}\n"
            f"Original Slot: {booking.get('session_date')} at {booking.get('time_slot')}\n"
            f"The time slot has been automatically reopened for new bookings."
        ),
        event_type="BookingCancelled",
    )
    flash(f"Booking {booking_id} has been cancelled and the slot reopened.", "info")
    return redirect(url_for("my_bookings"))


# ---------------------------------------------------------------------------
# Authentication Routes
# ---------------------------------------------------------------------------


@app.route("/register", methods=["GET", "POST"])
def register():
    """Register a new client account in CaptureMoments_Users."""
    if "user_email" in session:
        return redirect(url_for("index"))

    if request.method == "POST":
        full_name = request.form.get("full_name", "").strip()
        email = request.form.get("email", "").strip().lower()
        phone = request.form.get("phone", "").strip()
        password = request.form.get("password", "")
        confirm_password = request.form.get("confirm_password", "")

        if not full_name or not email or not password:
            flash("Full name, email, and password are required.", "danger")
            return render_template("register.html")

        if len(password) < 6:
            flash("Password must be at least 6 characters long.", "danger")
            return render_template("register.html")

        if password != confirm_password:
            flash("Passwords do not match.", "danger")
            return render_template("register.html")

        try:
            if get_user_by_email(email):
                flash("An account with that email already exists.", "warning")
                return render_template("register.html")

            user_data = {
                "user_id": f"USR-{uuid.uuid4().hex[:8].upper()}",
                "full_name": full_name,
                "email": email,
                "phone": phone,
                "password_hash": generate_password_hash(password),
                "role": "client",
                "created_at": utc_now_iso(),
            }
            save_user(user_data)
        except (ClientError, NoCredentialsError, BotoCoreError, RuntimeError) as exc:
            flash(f"Registration failed (DynamoDB error): {exc}", "danger")
            return render_template("register.html")

        send_sns_notification(
            f"New Client Registered - {full_name}",
            (
                f"A new client registered on CaptureMoments Photography.\n\n"
                f"Name: {full_name}\n"
                f"Email: {email}\n"
                f"Phone: {phone or 'Not provided'}\n"
                f"Registered At: {user_data['created_at']}"
            ),
            event_type="ClientRegistered",
        )

        session["user_email"] = email
        session["user_name"] = full_name
        session["user_role"] = "client"
        flash(f"Welcome to CaptureMoments, {full_name}!", "success")
        return redirect(url_for("photographers_list"))

    return render_template("register.html")


@app.route("/login", methods=["GET", "POST"])
def login():
    """Authenticate a client or administrative staff user."""
    if "user_email" in session:
        return redirect(
            url_for("admin_dashboard")
            if session.get("user_role") == "admin"
            else url_for("index")
        )

    if request.method == "POST":
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")
        next_url = request.args.get("next") or request.form.get("next") or ""

        try:
            user = get_user_by_email(email)
        except (ClientError, NoCredentialsError, BotoCoreError, RuntimeError) as exc:
            flash(f"Database login error: {exc}", "danger")
            return render_template("login.html")

        if not user or not check_password_hash(user.get("password_hash", ""), password):
            flash("Invalid email or password.", "danger")
            return render_template("login.html")

        session["user_email"] = user["email"]
        session["user_name"] = user.get("full_name", "User")
        session["user_role"] = user.get("role", "client")

        flash(f"Signed in as {session['user_name']}.", "success")
        if next_url and next_url.startswith("/"):
            return redirect(next_url)
        if session["user_role"] == "admin":
            return redirect(url_for("admin_dashboard"))
        return redirect(url_for("photographers_list"))

    return render_template("login.html")


@app.route("/logout")
def logout():
    """Sign out the current user."""
    session.clear()
    flash("You have been signed out.", "info")
    return redirect(url_for("index"))


# ---------------------------------------------------------------------------
# Administrative Staff Portal Routes
# ---------------------------------------------------------------------------


def get_aws_service_diagnostics():
    """Inspect live AWS IAM, DynamoDB, and SNS connectivity for the Admin portal."""
    if USE_LOCAL_STORAGE:
        return {
            "mode": "Local In-Memory Mode",
            "region": AWS_REGION,
            "iam_identity": "Local Demo Mode (USE_LOCAL_STORAGE=true)",
            "tables": {
                DYNAMODB_USERS_TABLE: "LOCAL",
                DYNAMODB_PHOTOGRAPHERS_TABLE: "LOCAL",
                DYNAMODB_BOOKINGS_TABLE: "LOCAL",
            },
            "sns_status": "Simulated Locally",
            "sns_topic_arn": SNS_TOPIC_ARN or "Not required in local mode",
        }

    diag = {
        "mode": "AWS Cloud Mode (Boto3)",
        "region": AWS_REGION,
        "iam_identity": "Not connected",
        "tables": {},
        "sns_status": "Not configured",
        "sns_topic_arn": SNS_TOPIC_ARN or "Not set (SNS_TOPIC_ARN)",
    }

    if sts_client is not None:
        try:
            identity = sts_client.get_caller_identity()
            diag["iam_identity"] = identity.get("Arn", "Connected")
        except (ClientError, NoCredentialsError, BotoCoreError) as exc:
            diag["iam_identity"] = f"Error: {exc}"

    for table_name in (
        DYNAMODB_USERS_TABLE,
        DYNAMODB_PHOTOGRAPHERS_TABLE,
        DYNAMODB_BOOKINGS_TABLE,
    ):
        try:
            table = get_table(table_name)
            diag["tables"][table_name] = table.table_status
        except (ClientError, NoCredentialsError, BotoCoreError, RuntimeError) as exc:
            diag["tables"][table_name] = f"Unavailable ({exc.__class__.__name__})"

    if SNS_TOPIC_ARN and sns_client is not None:
        try:
            attrs = sns_client.get_topic_attributes(TopicArn=SNS_TOPIC_ARN).get(
                "Attributes", {}
            )
            confirmed = attrs.get("SubscriptionsConfirmed", "0")
            pending = attrs.get("SubscriptionsPending", "0")
            diag["sns_status"] = (
                f"Connected ({confirmed} confirmed, {pending} pending subscribers)"
            )
        except (ClientError, NoCredentialsError, BotoCoreError) as exc:
            diag["sns_status"] = f"Error: {exc}"

    return diag


@app.route("/admin")
@admin_required
def admin_dashboard():
    """Admin portal for managing reservations, photographer schedules, and AWS status."""
    status_filter = request.args.get("status", "").strip()
    photographer_filter = request.args.get("photographer_id", "").strip()

    bookings = []
    photographers = []
    try:
        bookings = get_all_bookings()
        photographers = get_all_photographers(active_only=False)
    except (ClientError, NoCredentialsError, BotoCoreError, RuntimeError) as exc:
        flash(f"Error loading admin records from DynamoDB: {exc}", "danger")

    filtered_bookings = []
    for b in bookings:
        if status_filter and b.get("status") != status_filter:
            continue
        if photographer_filter and b.get("photographer_id") != photographer_filter:
            continue
        filtered_bookings.append(b)

    stats = {
        "total_bookings": len(bookings),
        "pending_bookings": sum(1 for b in bookings if b.get("status") == "Pending"),
        "confirmed_bookings": sum(1 for b in bookings if b.get("status") == "Confirmed"),
        "completed_bookings": sum(1 for b in bookings if b.get("status") == "Completed"),
        "total_revenue": sum(
            int(b.get("total_price", 0))
            for b in bookings
            if b.get("status") in ("Confirmed", "Completed")
        ),
        "active_photographers": sum(1 for p in photographers if p.get("is_active", True)),
    }

    aws_diag = get_aws_service_diagnostics()

    return render_template(
        "admin_dashboard.html",
        bookings=filtered_bookings,
        photographers=photographers,
        stats=stats,
        status_filter=status_filter,
        photographer_filter=photographer_filter,
        aws_diag=aws_diag,
    )


@app.route("/admin/bookings/<booking_id>/status", methods=["POST"])
@admin_required
def admin_update_booking_status(booking_id):
    """Approve, complete, or cancel a reservation and send an automated SNS email."""
    new_status = request.form.get("status", "").strip()
    if new_status not in ("Pending", "Confirmed", "Completed", "Cancelled"):
        flash("Invalid booking status.", "danger")
        return redirect(url_for("admin_dashboard"))

    booking = get_booking_by_id(booking_id)
    if not booking:
        flash("Booking not found.", "danger")
        return redirect(url_for("admin_dashboard"))

    try:
        update_booking_status_db(booking_id, new_status)
    except (ClientError, NoCredentialsError, BotoCoreError, RuntimeError) as exc:
        flash(f"Failed to update booking in DynamoDB: {exc}", "danger")
        return redirect(url_for("admin_dashboard"))

    sns_ok, sns_detail = send_sns_notification(
        f"Booking {new_status} - {booking_id}",
        (
            f"Reservation Status Update from CaptureMoments Photography\n\n"
            f"Booking ID: {booking_id}\n"
            f"New Status: {new_status}\n"
            f"Client: {booking.get('client_name')} ({booking.get('client_email')})\n"
            f"Photographer: {booking.get('photographer_name')}\n"
            f"Session: {booking.get('session_type')} on {booking.get('session_date')} at {booking.get('time_slot')}\n"
            f"Updated By: {session.get('user_email')}\n"
        ),
        event_type=f"Booking{new_status}",
    )
    flash(
        f"Booking {booking_id} updated to '{new_status}'. SNS: {sns_detail}",
        "success" if sns_ok else "info",
    )
    return redirect(url_for("admin_dashboard"))


@app.route("/admin/photographers/add", methods=["POST"])
@admin_required
def admin_add_photographer():
    """Add a new photographer profile to CaptureMoments_Photographers."""
    name = request.form.get("name", "").strip()
    specialty = request.form.get("specialty", "").strip()
    location = request.form.get("location", "").strip()
    bio = request.form.get("bio", "").strip()

    try:
        hourly_rate = int(request.form.get("hourly_rate", "180"))
        experience_years = int(request.form.get("experience_years", "3"))
    except ValueError:
        flash("Hourly rate and experience must be valid numbers.", "danger")
        return redirect(url_for("admin_dashboard"))

    slots = request.form.getlist("available_slots")
    if not slots:
        slots = list(DEFAULT_TIME_SLOTS)

    if not name or not specialty:
        flash("Photographer name and specialty are required.", "danger")
        return redirect(url_for("admin_dashboard"))

    initials = "".join(part[0].upper() for part in name.split()[:2]) or "CM"
    photographer_id = f"PG-{uuid.uuid4().hex[:5].upper()}"

    photographer_data = {
        "photographer_id": photographer_id,
        "name": name,
        "specialty": specialty,
        "location": location or "Studio & On-Location",
        "experience_years": max(1, experience_years),
        "hourly_rate": max(50, hourly_rate),
        "rating": "4.9",
        "bio": bio or f"Professional {specialty} photographer at CaptureMoments.",
        "available_slots": slots,
        "unavailable_dates": [],
        "is_active": True,
        "accent_color": "#b47b44",
        "initials": initials,
    }

    try:
        save_photographer(photographer_data)
        flash(f"Added photographer {name} ({photographer_id}).", "success")
    except (ClientError, NoCredentialsError, BotoCoreError, RuntimeError) as exc:
        flash(f"Failed to save photographer: {exc}", "danger")

    return redirect(url_for("admin_dashboard"))


@app.route("/admin/photographers/<photographer_id>/schedule", methods=["POST"])
@admin_required
def admin_update_photographer_schedule(photographer_id):
    """Update a photographer's time slots, blocked dates, hourly rate, and active flag."""
    photographer = get_photographer_by_id(photographer_id)
    if not photographer:
        flash("Photographer not found.", "danger")
        return redirect(url_for("admin_dashboard"))

    slots = request.form.getlist("available_slots")
    raw_blocked = request.form.get("unavailable_dates", "")
    blocked_dates = sorted(
        {
            d.strip()
            for d in raw_blocked.split(",")
            if d.strip()
        }
    )

    try:
        hourly_rate = int(request.form.get("hourly_rate", photographer.get("hourly_rate", 180)))
    except ValueError:
        hourly_rate = int(photographer.get("hourly_rate", 180))

    is_active = request.form.get("is_active") == "on"

    photographer["available_slots"] = slots
    photographer["unavailable_dates"] = blocked_dates
    photographer["hourly_rate"] = max(50, hourly_rate)
    photographer["is_active"] = is_active

    try:
        save_photographer(photographer)
        flash(f"Updated schedule for {photographer['name']}.", "success")
    except (ClientError, NoCredentialsError, BotoCoreError, RuntimeError) as exc:
        flash(f"Failed to update schedule: {exc}", "danger")

    return redirect(url_for("admin_dashboard"))


@app.route("/admin/sns/test", methods=["POST"])
@admin_required
def admin_test_sns():
    """Send a test email notification via Amazon SNS from the Admin portal."""
    ok, detail = send_sns_notification(
        "Test Notification from Admin Portal",
        (
            f"Hello from CaptureMoments Photography!\n\n"
            f"This is a test notification triggered by {session.get('user_email')} "
            f"at {utc_now_iso()} to verify Amazon SNS email delivery."
        ),
        event_type="AdminTest",
    )
    flash(f"Amazon SNS Test Result: {detail}", "success" if ok else "danger")
    return redirect(url_for("admin_dashboard"))


@app.route("/health")
def health_check():
    """Health check endpoint for Amazon EC2 / Load Balancer monitoring."""
    return jsonify(
        {
            "status": "healthy",
            "service": "CaptureMoments Photography",
            "mode": "local" if USE_LOCAL_STORAGE else "aws",
            "region": AWS_REGION,
        }
    )


# Seed starter data when app initializes
seed_initial_data()

if __name__ == "__main__":
    port = int(os.getenv("PORT", "5000"))
    debug_mode = os.getenv("FLASK_DEBUG", "false").lower() == "true"
    app.run(host="0.0.0.0", port=port, debug=debug_mode)
