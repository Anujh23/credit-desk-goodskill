from fastapi import FastAPI, Request, UploadFile, File, Form, Query
from fastapi.concurrency import run_in_threadpool
import logging
from fastapi.responses import JSONResponse, HTMLResponse, FileResponse, StreamingResponse, Response
from fastapi.staticfiles import StaticFiles
from fastapi.middleware.cors import CORSMiddleware
import asyncio
import json
import requests
import re
import uuid
import os
import jwt
import xml.etree.ElementTree as ET
import tempfile
import socket
import ipaddress
from urllib.parse import urlparse, unquote
from datetime import datetime, timezone, timedelta
from dotenv import load_dotenv
from scoring import calculate_sanction
from analyzer import analyze_transactions
from domain_rules import check_domain
from payslip_check import check_payslip, PayslipPasswordError, NotPayslipError
from bsa import analyze_statement as bsa_analyze, BsaError
from database import (search_customer, list_products, process_uploaded_files,
                       save_bank_statement, search_bank_statements, get_bank_statement, delete_bank_statement,
                       calculate_behavior_score, init_db, verify_user, get_user, log_activity,
                       insert_credit_analysis, update_credit_analysis_pd)

load_dotenv()

logger = logging.getLogger(__name__)

app = FastAPI(docs_url=None, redoc_url=None)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["https://credit-desk-goodskill.onrender.com"],
    allow_methods=["*"],
    allow_headers=["*"],
)


app.mount("/static", StaticFiles(directory="static"), name="static")

@app.get("/health")
def health():
    return {"status": "ok"}

BASE_URL = "https://goodskill.fiulive.finfactor.co.in/finsense/API/V2"

# Finsense credentials loaded server-side only
FINSENSE_USER_ID = os.getenv("AA_FINSENSE_USER_ID", "")
FINSENSE_PASSWORD = os.getenv("AA_FINSENSE_PASSWORD", "")


def get_header():
    """Generate fresh header with new rid and current timestamp."""
    return {
        "rid": str(uuid.uuid4()),
        "ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "+0000",
        "channelId": "finsense"
    }


def auth_headers(token):
    """Build authorization headers."""
    return {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
        "Accept": "application/json"
    }


def safe_request(method, url, **kwargs):
    """Make a request with connection error handling."""
    try:
        resp = requests.request(method, url, **kwargs)
        try:
            return JSONResponse(content=resp.json(), status_code=resp.status_code)
        except Exception:
            return JSONResponse(content={"error": resp.text}, status_code=resp.status_code)
    except requests.exceptions.ConnectionError:
        return JSONResponse(content={"error": "Cannot connect to Finsense server. Check your network/VPN."}, status_code=503)
    except Exception as e:
        return JSONResponse(content={"error": str(e)}, status_code=500)


JWT_SECRET = os.getenv("JWT_SECRET", "")
JWT_EXPIRY_HOURS = 12


def get_current_user(request: Request) -> str:
    """Extract username from JWT in Authorization header. Returns 'anonymous' if missing/invalid."""
    auth_header = request.headers.get("Authorization", "")
    if auth_header.startswith("Bearer "):
        try:
            payload = jwt.decode(auth_header[7:], JWT_SECRET, algorithms=["HS256"])
            return payload.get("sub", "anonymous")
        except Exception:
            pass
    return "anonymous"


def track(request: Request, action: str, details: str = None):
    """Log user activity with IP address."""
    username = get_current_user(request)
    ip = request.client.host if request.client else None
    try:
        log_activity(username, action, details, ip)
    except Exception as e:
        # Activity logging must never break the user's request
        logger.warning(f"Activity log failed for {action}: {e}")


# Paths reachable without a valid JWT — everything else under /api (and /calculate) requires login
PUBLIC_API_PATHS = {"/api/auth/login", "/api/auth/verify"}


@app.middleware("http")
async def enforce_login(request: Request, call_next):
    path = request.url.path
    if (path.startswith("/api/") or path == "/calculate") and path not in PUBLIC_API_PATHS:
        if get_current_user(request) == "anonymous":
            return JSONResponse(content={"error": "Session expired. Please log in again."}, status_code=401)
    return await call_next(request)


# ─── Auth Routes ─────────────────────────────────────────────

@app.post("/api/auth/login")
async def auth_login(request: Request):
    body = await request.json()
    username = body.get("username", "").strip()
    password = body.get("password", "")
    if not username or not password:
        return JSONResponse(content={"error": "Username and password required"}, status_code=400)
    user = verify_user(username, password)
    if not user:
        return JSONResponse(content={"error": "Invalid username or password"}, status_code=401)
    payload = {
        "sub": user["username"],
        "role": user["role"],
        "exp": datetime.now(timezone.utc) + timedelta(hours=JWT_EXPIRY_HOURS),
        "iat": datetime.now(timezone.utc),
    }
    token = jwt.encode(payload, JWT_SECRET, algorithm="HS256")
    log_activity(username, "LOGIN", "JWT login", request.client.host if request.client else None)
    return {"token": token, "username": user["username"], "role": user["role"]}


@app.post("/api/auth/refresh")
async def auth_refresh(request: Request):
    """Sliding session: swap a still-valid token for a fresh JWT_EXPIRY_HOURS one.

    The frontend calls this while the CM is active (token older than 30 min), so
    an active user is never logged out; only JWT_EXPIRY_HOURS of inactivity is.
    enforce_login has already rejected missing/expired tokens. A member removed
    from the users table gets 401 here and the frontend logs them out.
    """
    username = get_current_user(request)
    user = get_user(username)
    if not user:
        return JSONResponse(content={"error": "Session expired. Please log in again."}, status_code=401)
    now = datetime.now(timezone.utc)
    token = jwt.encode({
        "sub": user["username"],
        "role": user["role"],
        "exp": now + timedelta(hours=JWT_EXPIRY_HOURS),
        "iat": now,
    }, JWT_SECRET, algorithm="HS256")
    return {"token": token}


@app.post("/api/auth/verify")
async def auth_verify(request: Request):
    auth_header = request.headers.get("Authorization", "")
    if not auth_header.startswith("Bearer "):
        return JSONResponse(content={"valid": False}, status_code=401)
    try:
        payload = jwt.decode(auth_header[7:], JWT_SECRET, algorithms=["HS256"])
        return {"valid": True, "username": payload["sub"], "role": payload["role"]}
    except jwt.ExpiredSignatureError:
        return JSONResponse(content={"valid": False, "error": "Token expired"}, status_code=401)
    except jwt.InvalidTokenError:
        return JSONResponse(content={"valid": False, "error": "Invalid token"}, status_code=401)


# ─── Page Routes ─────────────────────────────────────────────

@app.get("/", response_class=HTMLResponse)
async def index():
    with open(os.path.join("static", "index.html"), encoding="utf-8") as f:
        return HTMLResponse(content=f.read())


# ─── Loan Calculator ─────────────────────────────────────────

@app.post("/calculate")
async def calculate(request: Request):
    data = await request.json()
    track(request, "LOAN_CALCULATE", f"Amount: {data.get('loan_amount')}")
    loan_amount = data["loan_amount"]
    start_date = datetime.strptime(data["start_date"], "%Y-%m-%d")
    end_date = datetime.strptime(data["end_date"], "%Y-%m-%d")
    interest_rate = data["interest_rate"]
    processing_fee = data["processing_fee"]

    days = (end_date - start_date).days
    if days <= 0:
        return JSONResponse(content={"detail": "End date must be after start date"}, status_code=400)

    interest_amount = loan_amount * (interest_rate / 100) * days
    gst_on_processing_fee = processing_fee * 0.18
    total_fees = processing_fee + gst_on_processing_fee
    disbursed_amount = loan_amount - total_fees
    total_repayment = loan_amount + interest_amount

    return {
        "loan_amount": round(loan_amount, 2),
        "disbursed_amount": round(disbursed_amount, 2),
        "days": days,
        "interest_rate": interest_rate,
        "interest_amount": round(interest_amount, 2),
        "processing_fee": round(processing_fee, 2),
        "gst_on_processing_fee": round(gst_on_processing_fee, 2),
        "total_fees": round(total_fees, 2),
        "total_repayment": round(total_repayment, 2)
    }


# ─── API Routes ──────────────────────────────────────────────

@app.post("/api/login")
async def login(request: Request):
    """1. User Login - get auth token. Uses server-side credentials (never sent to browser)."""
    payload = {
        "header": get_header(),
        "body": {
            "userId": FINSENSE_USER_ID,
            "password": FINSENSE_PASSWORD
        }
    }
    return safe_request("POST", f"{BASE_URL}/User/Login", json=payload)


@app.post("/api/consent-request")
async def consent_request(request: Request):
    """2. Create Consent Request."""
    data = await request.json()
    track(request, "CONSENT_REQUEST", f"CustId: {data.get('custId')}")
    token = data.pop("token")
    payload = {
        "header": get_header(),
        "body": {
            "custId": data["custId"],
            "consentDescription": data.get("consentDescription", "Wealth Management Service"),
            "consentTemplates": data.get("consentTemplates", ["BANK_STATEMENT_ONETIME_SALARY"]),
            "userSessionId": data.get("userSessionId", "sessionid123"),
            "redirectUrl": data.get("redirectUrl", "https://google.co.in")
        }
    }
    return safe_request("POST", f"{BASE_URL}/ConsentRequests", json=payload, headers=auth_headers(token))


@app.post("/api/consent-request-plus")
async def consent_request_plus(request: Request):
    """3. Consent Request Plus (CRP) - used for periodic consent."""
    data = await request.json()
    track(request, "CONSENT_REQUEST_PLUS", f"CustId: {data.get('custId')}")
    token = data.pop("token")
    body = {
        "custId": data["custId"],
        "consentDescription": data.get("consentDescription", "Wealth Management Service"),
        "templateName": data.get("templateName", "BANK_STATEMENT_PERIODIC_SALARY"),
        "userSessionId": data.get("userSessionId", "sessionid123"),
        "redirectUrl": data.get("redirectUrl", "https://google.co.in"),
        "fip": data.get("fip", [])
    }
    if data.get("ConsentDetails"):
        body["ConsentDetails"] = data["ConsentDetails"]
    payload = {
        "header": get_header(),
        "body": body
    }
    return safe_request("POST", f"{BASE_URL}/ConsentRequestPlus", json=payload, headers=auth_headers(token))


@app.post("/api/consent-status")
async def consent_status(request: Request):
    """4. Check Consent Status."""
    data = await request.json()
    token = data["token"]
    consent_handle = data["consentHandle"]
    cust_id = data["custId"]
    return safe_request("GET", f"{BASE_URL}/ConsentStatus/{consent_handle}/{cust_id}", headers=auth_headers(token))


@app.post("/api/consent-details")
async def consent_details(request: Request):
    """5. Get Consent Details by ID."""
    data = await request.json()
    token = data["token"]
    consent_id = data["consentId"]
    return safe_request("GET", f"{BASE_URL}/Consent/{consent_id}", headers=auth_headers(token))


@app.post("/api/fi-request")
async def fi_request(request: Request):
    """6. FI Request - Request financial information."""
    data = await request.json()
    track(request, "FI_REQUEST", f"CustId: {data.get('custId')}")
    token = data.pop("token")
    payload = {
        "header": get_header(),
        "body": {
            "custId": data["custId"],
            "consentHandleId": data["consentHandleId"],
            "consentId": data["consentId"],
            "dateTimeRangeFrom": data["dateTimeRangeFrom"],
            "dateTimeRangeTo": data["dateTimeRangeTo"]
        }
    }
    return safe_request("POST", f"{BASE_URL}/FIRequest", json=payload, headers=auth_headers(token))


@app.post("/api/fi-status")
async def fi_status(request: Request):
    """7. FI Status - Check data fetch status."""
    data = await request.json()
    token = data["token"]
    consent_id = data["consentId"]
    session_id = data["sessionId"]
    consent_handle_id = data["consentHandleId"]
    cust_id = data["custId"]
    return safe_request("GET", f"{BASE_URL}/FIStatus/{consent_id}/{session_id}/{consent_handle_id}/{cust_id}", headers=auth_headers(token))


@app.post("/api/fi-data-fetch")
async def fi_data_fetch(request: Request):
    """8. FI Data Fetch - Get actual financial data."""
    data = await request.json()
    track(request, "FI_DATA_FETCH", f"ConsentHandle: {data.get('consentHandle')}")
    token = data["token"]
    consent_handle = data["consentHandle"]
    session_id = data["sessionId"]
    params = {}
    if data.get("linkRefNumber"):
        params["linkRefNumber"] = data["linkRefNumber"]
    return safe_request("GET", f"{BASE_URL}/FIDataFetch/{consent_handle}/{session_id}", headers=auth_headers(token), params=params)


@app.post("/api/parse-fi-data")
async def parse_fi_data(request: Request):
    """Parse XML bank statement data from FI fetch response into structured JSON."""
    data = await request.json()
    accounts = []
    try:
        fi_data_list = data.get("fiData", [])
        for fi_item in fi_data_list:
            fip_id = fi_item.get("fipId", "Unknown FIP")
            for datum in fi_item.get("data", []):
                link_ref = datum.get("linkRefNumber", "")
                masked_acc = datum.get("maskedAccNumber", "")
                xml_data = datum.get("decryptedFI", "") or datum.get("data", "")
                if not xml_data:
                    accounts.append({
                        "fipId": fip_id,
                        "linkRefNumber": link_ref,
                        "maskedAccNumber": masked_acc,
                        "error": "No data available"
                    })
                    continue
                try:
                    root = ET.fromstring(xml_data)
                    ns = {"aa": root.tag.split("}")[0].strip("{")} if "}" in root.tag else {}
                    prefix = "aa:" if ns else ""
                    acc_info = {
                        "fipId": fip_id,
                        "linkRefNumber": link_ref,
                        "maskedAccNumber": masked_acc or root.attrib.get("maskedAccNumber", ""),
                        "type": root.attrib.get("type", ""),
                        "accountType": root.attrib.get("type", "deposit"),
                    }
                    # Parse Profile
                    profile_el = root.find(f".//{prefix}Profile", ns) or root.find(".//{*}Profile")
                    if profile_el is not None:
                        holders = profile_el.find(f".//{prefix}Holders", ns) or profile_el.find(".//{*}Holders")
                        if holders is not None:
                            holder = holders.find(f"{prefix}Holder", ns) or holders.find("{*}Holder")
                            if holder is not None:
                                acc_info["holderName"] = holder.attrib.get("name", "")
                                acc_info["pan"] = holder.attrib.get("pan", "")
                                acc_info["email"] = holder.attrib.get("email", "")
                                acc_info["mobile"] = holder.attrib.get("mobile", "")
                    # Parse Summary
                    summary_el = root.find(f".//{prefix}Summary", ns) or root.find(".//{*}Summary")
                    if summary_el is not None:
                        acc_info["summary"] = dict(summary_el.attrib)
                    # Parse Transactions
                    txns = []
                    for txn_el in root.iter():
                        if "Transaction" in txn_el.tag and txn_el.tag != root.tag:
                            txns.append(dict(txn_el.attrib))
                    acc_info["transactions"] = txns
                    acc_info["transactionCount"] = len(txns)
                    accounts.append(acc_info)
                except ET.ParseError:
                    accounts.append({
                        "fipId": fip_id,
                        "linkRefNumber": link_ref,
                        "maskedAccNumber": masked_acc,
                        "error": "Could not parse XML data",
                        "rawData": xml_data[:500]
                    })
    except Exception as e:
        return JSONResponse(content={"error": str(e)}, status_code=400)
    return {"accounts": accounts}


@app.post("/api/analyze-statement")
async def analyze_statement(request: Request):
    """Analyze bank transactions server-side. Patterns never reach the browser."""
    try:
        data = await request.json()
        track(request, "ANALYZE_STATEMENT", f"Txn count: {len(data.get('transactions', []))}")
        transactions = data.get('transactions', [])
        if not transactions:
            return JSONResponse(content={"error": "No transactions provided"}, status_code=400)
        result = analyze_transactions(transactions)
        return {"success": True, **result}
    except Exception as e:
        return JSONResponse(content={"error": str(e)}, status_code=500)


@app.post("/api/analyze-credit")
async def analyze_credit(request: Request):
    try:
        data = await request.json()
        track(request, "CREDIT_ANALYSIS", f"Income: {data.get('monthly_income')}, CIBIL: {data.get('cibil')}")
        required = ['monthly_income', 'fixed_obligations', 'cibil', 'cibil_overdue', 'emi_loan', 'payday_running', 'residence_type', 'enach_bounce']
        for f in required:
            if f not in data:
                return JSONResponse(content={"error": f"Missing field: {f}"}, status_code=400)
        processed = {
            'monthly_income': int(data['monthly_income']),
            'fixed_obligations': int(data['fixed_obligations']),
            'cibil': int(data['cibil']),
            'cibil_overdue': int(data['cibil_overdue']),
            'emi_loan': int(data['emi_loan']),
            'payday_running': int(data['payday_running']),
            'residence_type': str(data['residence_type']).lower(),
            'enach_bounce': int(data['enach_bounce']),
            'docs_collected': int(data.get('docs_collected', 0)),
        }

        # Validate input ranges — reject if out of bounds
        rejection_reasons = []
        if not (300 <= processed['cibil'] <= 900):
            rejection_reasons.append('CIBIL Score out of range')
        if processed['cibil_overdue'] > 10:
            rejection_reasons.append('Too many CIBIL Overdues')
        if processed['emi_loan'] > 10:
            rejection_reasons.append('Too many Active EMI/Loans')
        if processed['payday_running'] > 10:
            rejection_reasons.append('Too many Running Payday Loans')
        if processed['enach_bounce'] > 10:
            rejection_reasons.append('Too many eNACH Bounces')

        username = get_current_user(request)
        lead_id = str(data.get('lead_id') or '').strip()[:50] or None

        if rejection_reasons:
            # Log rejected analysis to DB
            try:
                row_id = insert_credit_analysis({
                    'created_by': username,
                    'lead_id': lead_id,
                    'monthly_salary': processed['monthly_income'],
                    'cibil_score': processed['cibil'],
                    'cibil_overdue': processed['cibil_overdue'],
                    'active_emi': processed['emi_loan'],
                    'payday_loans': processed['payday_running'],
                    'residence_type': processed['residence_type'],
                    'enach_bounces': processed['enach_bounce'],
                    'status': 'Cannot be Approved',
                    'worthiness_score': 0,
                    'obligation_pct': 0,
                    'sanction_pct_min': 0, 'sanction_pct_max': 0,
                    'sanction_min': 0, 'sanction_max': 0,
                })
            except Exception as e:
                logger.warning(f"Failed to log credit analysis: {e}")
                row_id = None

            return {
                'analysis_id': row_id,
                'approval_status': 'Cannot be Approved',
                'customer_worthiness': 0,
                'max_score': 10.0,
                'obligation_ratio': 0,
                'sanction_amount_range': '₹0',
                'sanction_percentage': {'min': 0, 'max': 0},
                'rejection_reasons': rejection_reasons
            }

        result = calculate_sanction(processed)

        # Parse sanction range for DB storage
        sanction_min = result.get('sanction_percentage', [0, 0])[0]
        sanction_max = result.get('sanction_percentage', [0, 0])[1]
        # Parse sanction amount range (e.g. "₹12,000 - ₹15,000")
        amounts = re.findall(r'[\d,]+', result.get('sanction_amount_range', ''))
        s_min = int(amounts[0].replace(',', '')) if len(amounts) >= 1 else 0
        s_max = int(amounts[1].replace(',', '')) if len(amounts) >= 2 else s_min

        try:
            row_id = insert_credit_analysis({
                'created_by': username,
                'lead_id': lead_id,
                'monthly_salary': processed['monthly_income'],
                'cibil_score': processed['cibil'],
                'cibil_overdue': processed['cibil_overdue'],
                'active_emi': processed['emi_loan'],
                'payday_loans': processed['payday_running'],
                'residence_type': processed['residence_type'],
                'enach_bounces': processed['enach_bounce'],
                'status': result['decision'],
                'worthiness_score': round(result['final_score'], 1),
                'obligation_pct': round(result['obligation_ratio'], 1),
                'sanction_pct_min': round(sanction_min, 2),
                'sanction_pct_max': round(sanction_max, 2),
                'sanction_min': s_min,
                'sanction_max': s_max,
            })
        except Exception as e:
            logger.warning(f"Failed to log credit analysis: {e}")
            row_id = None

        return {
            'analysis_id': row_id,
            'approval_status': result['decision'],
            'customer_worthiness': round(result['final_score'], 1),
            'max_score': 10.0,
            'obligation_ratio': round(result['obligation_ratio'], 1),
            'sanction_amount_range': result['sanction_amount_range'],
            'sanction_percentage': {
                'min': round(result['sanction_percentage'][0], 2),
                'max': round(result['sanction_percentage'][1], 2)
            }
        }
    except ValueError as e:
        return JSONResponse(content={"error": f"Invalid input values: {str(e)}"}, status_code=400)
    except Exception as e:
        return JSONResponse(content={"error": f"Server error: {str(e)}"}, status_code=500)


@app.post("/api/update-pd-details")
async def update_pd_details(request: Request):
    """Update PD details on an existing credit analysis row."""
    try:
        data = await request.json()
        analysis_id = data.get('analysis_id')
        if not analysis_id:
            return JSONResponse(content={"error": "Missing analysis_id"}, status_code=400)

        track(request, "PD_UPDATE", f"Analysis ID: {analysis_id}, Customer: {data.get('customer_name')}")

        def parse_num(val):
            """Strip commas, dashes, currency symbols — return float or None."""
            if val is None: return None
            cleaned = str(val).replace(',', '').replace('₹', '').replace('-', '').strip()
            try: return float(cleaned) if cleaned else None
            except ValueError: return None

        sanction_amount = parse_num(data.get('sanction_amount'))
        admin_fee = parse_num(data.get('admin_fee'))
        roi = parse_num(data.get('roi'))
        repay = data.get('repayment_date') or None

        days_raw = str(data.get('num_days', '') or '').replace('Days', '').replace('days', '').replace('-', '').strip()
        try: num_days = int(days_raw) if days_raw else None
        except ValueError: num_days = None

        pd_data = {
            'customer_name': data.get('customer_name') or None,
            'location': data.get('location') or None,
            'case_type': data.get('case_type') or None,
            'contact_number': data.get('contact_number') or None,
            'home_address': data.get('home_address') or None,
            'office_address': data.get('office_address') or None,
            'salary_bank': data.get('salary_bank') or None,
            'sanction_amount': sanction_amount,
            'roi': roi,
            'admin_fee': admin_fee,
            'repayment_date': repay,
            'num_days': num_days,
            'pd_location_time': data.get('pd_location_time') or None,
            'verification_type': data.get('verification_type') or None,
            'remarks': data.get('remarks') or None,
        }

        updated = update_credit_analysis_pd(analysis_id, pd_data)
        if updated:
            return {"success": True, "message": "PD details saved"}
        else:
            return JSONResponse(content={"error": "Analysis record not found"}, status_code=404)

    except Exception as e:
        return JSONResponse(content={"error": f"Server error: {str(e)}"}, status_code=500)


# ─── Customer Insights Routes ────────────────────────────────

@app.get("/api/ci-databases")
async def ci_databases():
    """List all customer insight product databases."""
    try:
        products = list_products()
        return {"databases": products}
    except Exception as e:
        return JSONResponse(content={"error": str(e)}, status_code=500)


@app.post("/api/ci-search")
async def ci_search(request: Request):
    """Search records by PAN, Name, or Mobile across all products."""
    data = await request.json()
    track(request, "CI_SEARCH", f"PAN: {data.get('pan')}, Name: {data.get('name')}, Mobile: {data.get('mobile')}")
    if not any([data.get("pan"), data.get("name"), data.get("mobile")]):
        return JSONResponse(content={"error": "At least one search parameter required"}, status_code=400)
    try:
        result = search_customer(pan=data.get("pan"), name=data.get("name"), mobile=data.get("mobile"))
        return result
    except Exception as e:
        return JSONResponse(content={"error": str(e)}, status_code=500)


@app.post("/api/behavior-score")
async def behavior_score(request: Request):
    """Calculate customer behavior score from loan history."""
    data = await request.json()
    track(request, "BEHAVIOR_SCORE", f"PAN: {data.get('pan')}, Name: {data.get('name')}, Mobile: {data.get('mobile')}")
    if not any([data.get("pan"), data.get("name"), data.get("mobile")]):
        return JSONResponse(content={"error": "Provide PAN, name, or mobile to search"}, status_code=400)
    try:
        result = calculate_behavior_score(pan=data.get("pan"), name=data.get("name"), mobile=data.get("mobile"))
        return result
    except Exception as e:
        return JSONResponse(content={"error": str(e)}, status_code=500)


@app.post("/api/ci-upload")
async def ci_upload(request: Request, disbursed: UploadFile = File(...), collection: UploadFile = File(...)):
    """Upload disbursed and collection CSV files."""
    track(request, "CI_UPLOAD", f"Files: {disbursed.filename}, {collection.filename}")
    import pandas as pd
    from io import StringIO, BytesIO

    def read_file(f_content, filename):
        ext = filename.lower().rsplit(".", 1)[-1] if "." in filename else ""
        if ext in ("xlsx", "xls"):
            return pd.read_excel(BytesIO(f_content), dtype=str)
        for enc in ("utf-8", "utf-8-sig", "latin-1", "cp1252"):
            try:
                return pd.read_csv(StringIO(f_content.decode(enc)), dtype=str)
            except UnicodeDecodeError:
                continue
        raise ValueError(f"Cannot decode {filename}")

    try:
        disbursed_content = await disbursed.read()
        collection_content = await collection.read()
        disbursed_df = read_file(disbursed_content, disbursed.filename)
        collection_df = read_file(collection_content, collection.filename)
        loan_col = disbursed_df.iloc[0].get("Loan No") or disbursed_df.iloc[0].get("Loan_No") or ""
        product = str(loan_col).strip()[:3].upper() or "UNK"
        result = process_uploaded_files(disbursed_df, collection_df, product)
        return {
            "success": True,
            "product": result["product"],
            "message": f"{result['product']}: {result['disbursed_inserted']} disbursed, {result['collection_inserted']} collection records processed"
        }
    except Exception as e:
        return JSONResponse(content={"error": str(e)}, status_code=500)


@app.post("/api/ci-export")
async def ci_export(request: Request):
    """Export records to CSV."""
    import pandas as pd
    data = await request.json()
    records = data.get("records", [])
    if not records:
        return JSONResponse(content={"error": "No records to export"}, status_code=400)
    try:
        df = pd.DataFrame(records)
        path = os.path.join(tempfile.gettempdir(), "ci_export.csv")
        df.to_csv(path, index=False)
        return FileResponse(path, media_type="text/csv", filename="customer_export.csv")
    except Exception as e:
        return JSONResponse(content={"error": str(e)}, status_code=500)


# ─── Bank Statement Storage Routes ────────────────────────────

@app.post("/api/save-statement")
async def api_save_statement(request: Request):
    """Save a fetched bank statement to the database."""
    data = await request.json()
    track(request, "SAVE_STATEMENT", f"Customer: {data.get('account', {}).get('holderName', 'unknown')}")
    account_data = data.get("account")
    if not account_data:
        return JSONResponse(content={"error": "No account data provided"}, status_code=400)
    try:
        result = save_bank_statement(account_data, created_by=data.get("created_by"))
        return result
    except Exception as e:
        return JSONResponse(content={"error": str(e)}, status_code=500)


@app.post("/api/search-statements")
async def api_search_statements(request: Request):
    """Search saved bank statements by customer name or mobile."""
    data = await request.json()
    track(request, "SEARCH_STATEMENTS", f"Name: {data.get('name')}, Mobile: {data.get('mobile')}")
    name = data.get("name")
    mobile = data.get("mobile")
    if not name and not mobile:
        return JSONResponse(content={"error": "Provide customer name or mobile number"}, status_code=400)
    try:
        results = search_bank_statements(name=name, mobile=mobile)
        return {"success": True, "results": results, "total": len(results)}
    except Exception as e:
        return JSONResponse(content={"error": str(e)}, status_code=500)


@app.get("/api/get-statement/{statement_id}")
async def api_get_statement(request: Request, statement_id: int):
    """Load a full saved bank statement by ID."""
    track(request, "VIEW_STATEMENT", f"Statement ID: {statement_id}")
    try:
        result = get_bank_statement(statement_id)
        if not result:
            return JSONResponse(content={"error": "Statement not found"}, status_code=404)
        return {"success": True, "statement": result}
    except Exception as e:
        return JSONResponse(content={"error": str(e)}, status_code=500)


@app.delete("/api/delete-statement/{statement_id}")
async def api_delete_statement(request: Request, statement_id: int, admin_key: str = Query(..., description="Admin key required to delete data")):
    """Delete a saved bank statement. Requires admin key."""
    track(request, "DELETE_STATEMENT", f"Statement ID: {statement_id}")
    expected_key = os.getenv("ADMIN_DELETE_KEY", "creditdesk-admin-delete")
    if admin_key != expected_key:
        return JSONResponse(content={"error": "Unauthorized. Admin access required to delete data."}, status_code=403)
    try:
        deleted = delete_bank_statement(statement_id)
        if not deleted:
            return JSONResponse(content={"error": "Statement not found"}, status_code=404)
        return {"success": True, "message": "Statement deleted"}
    except Exception as e:
        return JSONResponse(content={"error": str(e)}, status_code=500)


# ─── Employment Verification Routes ──────────────────────────

CASHFREE_CLIENT_ID = os.getenv("Client_ID", "").strip()
CASHFREE_CLIENT_SECRET = os.getenv("Client_Secret", "").strip()
CASHFREE_EMPLOYMENT_URL = "https://api.cashfree.com/verification/advance-employment"


@app.post("/api/verify-employment")
async def verify_employment(request: Request):
    """Verify employment via Cashfree Advance Employment API (UAN/EPFO). Accepts phone OR uan."""
    data = await request.json()
    phone = (data.get("phone") or "").strip()
    uan = (data.get("uan") or "").strip()
    track(request, "VERIFY_EMPLOYMENT", f"phone={phone or '-'} uan={uan or '-'}")
    if not phone and not uan:
        return JSONResponse(content={"error": "Provide either phone (10 digits) or uan (12 digits)."}, status_code=400)
    if phone and (len(phone) != 10 or not phone.isdigit()):
        return JSONResponse(content={"error": "Phone must be 10 digits."}, status_code=400)
    if uan and (len(uan) != 12 or not uan.isdigit()):
        return JSONResponse(content={"error": "UAN must be 12 digits."}, status_code=400)
    if not CASHFREE_CLIENT_ID or not CASHFREE_CLIENT_SECRET:
        return JSONResponse(content={"error": "Cashfree credentials not configured on server."}, status_code=500)
    verification_id = f"emp-{uuid.uuid4().hex[:16]}"
    body = {"verification_id": verification_id}
    if phone:
        body["phone"] = phone
    if uan:
        body["uan"] = uan
    try:
        resp = requests.post(
            CASHFREE_EMPLOYMENT_URL,
            json=body,
            headers={
                "x-client-id": CASHFREE_CLIENT_ID,
                "x-client-secret": CASHFREE_CLIENT_SECRET,
                "Content-Type": "application/json",
            },
            timeout=20,
        )
        return JSONResponse(content=resp.json(), status_code=resp.status_code)
    except requests.exceptions.ConnectionError:
        return JSONResponse(content={"error": "Cannot connect to Cashfree employment verification service."}, status_code=503)
    except Exception as e:
        return JSONResponse(content={"error": str(e)}, status_code=500)


# ─── Domain / Work-Email Verification (Harbor B2B) ───────────

HARBOR_API_KEY = os.getenv("HARBOR_API_KEY", "").strip()
HARBOR_VERIFY_EMAIL_URL = os.getenv(
    "HARBOR_VERIFY_EMAIL_URL",
    "https://harbor-efbv.onrender.com/api/b2b/verify-email",
).strip()


@app.post("/api/verify-domain")
async def verify_domain(request: Request):
    """Verify a work email's domain against a company name via Harbor B2B API.

    Confirms whether an applicant's work email genuinely belongs to their
    claimed employer (domain match + MX + domain age) — an employer-authenticity
    signal for the credit manager.
    """
    data = await request.json()
    email = (data.get("email") or "").strip()
    company = (data.get("company") or "").strip()
    if not email or "@" not in email:
        track(request, "VERIFY_DOMAIN", f"email={email or '-'} company={company or '-'}")
        return JSONResponse(content={"error": "Enter a valid work email address."}, status_code=400)

    # Local rules first (generic / disposable provider, staffing company).
    # A reject skips Harbor, so it costs nothing.
    local = check_domain(email, company)
    rule = f" rule={local['level']}:{local['rule']}" if local else ""
    track(request, "VERIFY_DOMAIN", f"email={email} company={company or '-'}{rule}")
    if local and local["level"] == "reject":
        return JSONResponse(content={
            "verdict": "REJECT",
            "email": email,
            "company": company,
            "domain": email.rsplit("@", 1)[1].strip().lower(),
            "local_check": local,
            "harbor_called": False,
        })

    if not HARBOR_API_KEY:
        return JSONResponse(content={"error": "Harbor API key not configured on server."}, status_code=500)
    body = {"email": email}
    if company:
        body["company"] = company
    try:
        resp = requests.post(
            HARBOR_VERIFY_EMAIL_URL,
            json=body,
            headers={
                "x-api-key": HARBOR_API_KEY,
                "Content-Type": "application/json",
            },
            timeout=90,  # render free tier can cold-start slowly
        )
        result = resp.json()
        if local and resp.ok and isinstance(result, dict):
            result["local_check"] = local  # "review" warning, shown on top of Harbor's verdict
        return JSONResponse(content=result, status_code=resp.status_code)
    except requests.exceptions.ConnectionError:
        return JSONResponse(content={"error": "Cannot connect to domain verification service."}, status_code=503)
    except Exception as e:
        return JSONResponse(content={"error": str(e)}, status_code=500)


# ─── Payslip Check (PDF forensics + Gemini verdict) ──────────

def _run_payslip_check(pdf_bytes: bytes, password: str, filename: str, progress=None) -> tuple[int, dict]:
    """Run the check and map its errors to (HTTP status, body)."""
    try:
        return 200, check_payslip(pdf_bytes, password, filename, progress)
    except PayslipPasswordError:
        return 400, {"error": "This payslip is password protected — enter the password (often the employee's PAN or date of birth).", "needs_password": True}
    except NotPayslipError as e:
        return 422, {"error": f"This is not a payslip. {e.reason} Upload the applicant's monthly salary slip.",
                     "not_payslip": True, "document_type": e.doc_type}
    except Exception as e:
        return 500, {"error": f"Could not read this PDF: {e}"}


@app.post("/api/payslip-check")
async def payslip_check(request: Request, file: UploadFile = File(...), password: str = Form(""),
                        stream: bool = Query(False)):
    """Check an uploaded payslip PDF for tampering.

    Reads file metadata and edit traces locally, then asks Gemini for a
    GENUINE / NEEDS_REVIEW / PROBABLY_FAKE / FAKE verdict. See payslip_check.py
    for what is (and isn't) sent to Google.

    With ?stream=1 the response is NDJSON: a {"type": "progress"} line as each
    stage starts (for the progress bar), then one {"type": "result"} line.
    """
    track(request, "PAYSLIP_CHECK", f"file={file.filename}")
    pdf_bytes = await file.read()
    if b"%PDF" not in pdf_bytes[:1024]:
        return JSONResponse(content={"error": "Upload the payslip as a PDF."}, status_code=400)
    if len(pdf_bytes) > 20 * 1024 * 1024:
        return JSONResponse(content={"error": "PDF is larger than 20 MB."}, status_code=400)
    filename = file.filename or ""

    if not stream:
        # Gemini can take 30-60s — run off the event loop so other users aren't blocked
        status, body = await run_in_threadpool(_run_payslip_check, pdf_bytes, password, filename)
        return JSONResponse(content=body, status_code=status)

    loop = asyncio.get_running_loop()
    queue: asyncio.Queue = asyncio.Queue()

    def progress(pct, upto, label):  # called from the worker thread
        loop.call_soon_threadsafe(queue.put_nowait, {"type": "progress", "pct": pct, "upto": upto, "label": label})

    async def run():
        status, body = await run_in_threadpool(_run_payslip_check, pdf_bytes, password, filename, progress)
        await queue.put({"type": "result", "status": status, "data": body})

    async def events():
        task = asyncio.create_task(run())
        while True:
            item = await queue.get()
            yield json.dumps(item) + "\n"
            if item["type"] == "result":
                break
        await task

    return StreamingResponse(events(), media_type="application/x-ndjson",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


# ─── BSA (Bank Statement Analyser) ───────────────────────────

@app.post("/api/bsa")
async def bsa_analyse(request: Request, file: UploadFile = File(...), password: str = Form("")):
    """Analyse a bank statement PDF and return the Excel report.

    Success replies with the .xlsx bytes (Content-Disposition attachment) so the
    frontend can offer a download; failures reply with JSON {"error": ...}.
    """
    track(request, "BSA", f"file={file.filename}")
    pdf_bytes = await file.read()
    if b"%PDF" not in pdf_bytes[:1024]:
        return JSONResponse(content={"error": "Upload the bank statement as a PDF."}, status_code=400)
    if len(pdf_bytes) > 10 * 1024 * 1024:  # BSA API limit
        return JSONResponse(content={"error": "PDF is larger than 10 MB."}, status_code=400)
    try:
        # the BSA API can take a while on long statements — keep it off the event loop
        xlsx = await run_in_threadpool(bsa_analyze, pdf_bytes, password, file.filename or "statement.pdf")
    except BsaError as e:
        body = {"error": e.message}
        if e.needs_password:
            body["needs_password"] = True
        return JSONResponse(content=body, status_code=e.status)
    except Exception as e:
        logger.exception("BSA analysis failed")
        return JSONResponse(content={"error": f"BSA analysis failed: {e}"}, status_code=500)
    stem = re.sub(r"[^A-Za-z0-9._-]+", "_", os.path.splitext(file.filename or "statement")[0]).strip("_") or "statement"
    return Response(content=xlsx,
                    media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    headers={"Content-Disposition": f'attachment; filename="{stem}_BSA.xlsx"'})


def _is_public_host(hostname: str) -> bool:
    """SSRF guard: True only if every resolved IP for hostname is a public address."""
    try:
        infos = socket.getaddrinfo(hostname, None)
    except Exception:
        return False
    if not infos:
        return False
    for info in infos:
        try:
            ip_obj = ipaddress.ip_address(info[4][0])
        except ValueError:
            return False
        if (ip_obj.is_private or ip_obj.is_loopback or ip_obj.is_link_local
                or ip_obj.is_reserved or ip_obj.is_multicast or ip_obj.is_unspecified):
            return False
    return True


def _proxy_msg(text: str, status: int = 200):
    return HTMLResponse(
        content='<div style="font:14px system-ui,sans-serif;padding:24px;color:#64748b;text-align:center;">' + text + '</div>',
        status_code=status,
    )


@app.get("/api/site-proxy")
async def site_proxy(request: Request, url: str = Query(default="")):
    """Fetch a company website server-side and re-serve it WITHOUT X-Frame-Options,
    injecting <base href> so its relative assets load from the real domain. Lets the
    Domain Verification preview show sites that block iframe embedding.

    SSRF-guarded: only public http(s) hosts on standard ports. Note: redirects are
    followed by requests; the initial host is validated (residual redirect/DNS-rebind
    risk is acceptable for this internal CM tool). JS-heavy SPA sites may render partially.
    """
    target = unquote(url or "").strip()
    parsed = urlparse(target)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        return _proxy_msg("Invalid URL.", 400)
    if parsed.port and parsed.port not in (80, 443):
        return _proxy_msg("Only standard web ports are allowed.", 400)
    if not _is_public_host(parsed.hostname):
        return _proxy_msg("This host is not allowed.", 400)
    try:
        resp = requests.get(
            target,
            headers={
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
                "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
                "Accept-Language": "en-US,en;q=0.9",
                "Accept-Encoding": "gzip, deflate",
                "Upgrade-Insecure-Requests": "1",
                "Sec-Fetch-Dest": "document",
                "Sec-Fetch-Mode": "navigate",
                "Sec-Fetch-Site": "none",
                "Sec-Fetch-User": "?1",
            },
            timeout=15,
            stream=True,
        )
    except requests.exceptions.RequestException:
        return _proxy_msg("Could not reach the site. Use the <b>Open</b> button to view it live.")

    status = resp.status_code
    ctype = resp.headers.get("Content-Type", "")
    if "text/html" not in ctype.lower():
        resp.close()
        return _proxy_msg("This site didn't return a viewable page. Use the <b>Open</b> button.")

    raw = b""
    for chunk in resp.iter_content(65536):
        raw += chunk
        if len(raw) > 4_000_000:  # cap ~4MB
            break
    resp.close()
    html = raw.decode(resp.encoding or "utf-8", errors="replace")

    # Enterprise bot-shields (Akamai/Cloudflare/Imperva) reject server-side fetches.
    # Show a clean fallback instead of their raw "Access Denied" page.
    sniff = html[:4000].lower()
    block_sigs = ("edgesuite.net", "you don't have permission to access", "access denied",
                  "attention required", "request unsuccessful", "incapsula",
                  "just a moment", "/cdn-cgi/")
    if status >= 400 or any(s in sniff for s in block_sigs):
        return _proxy_msg("This site blocks automated preview (bot protection). "
                          "Click <b>Open</b> to view it live in a new tab.")

    # Drop page-level CSP / X-Frame meta that could block rendering when re-served
    html = re.sub(
        r'<meta[^>]+http-equiv=["\']?(content-security-policy|x-frame-options)["\']?[^>]*>',
        "", html, flags=re.IGNORECASE)
    # Inject <base> so relative CSS/images/fonts resolve to the real domain
    base_tag = '<base href="' + parsed.scheme + '://' + parsed.netloc + '/">'
    if re.search(r"<head[^>]*>", html, flags=re.IGNORECASE):
        html = re.sub(r"(<head[^>]*>)", lambda m: m.group(1) + base_tag, html, count=1, flags=re.IGNORECASE)
    else:
        html = base_tag + html

    return HTMLResponse(content=html, status_code=200)


@app.on_event("startup")
async def startup():
    """Initialize database tables and connection pool on app startup."""
    init_db()


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("app:app", host="127.0.0.1", port=5000, reload=True)
