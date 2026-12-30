#!/usr/bin/env python3
"""
NSS Unit 72 Blood App — Instant Direct Alert & Alarm Backend (Zero external dependencies!)
------------------------------------------------------------------------------------------
- No approval workflow: blood requests go LIVE immediately in <1 second
- Broadcasts real-time SSE alarm events (/api/events) to all connected phones instantly
- Dispatches patient-details-only WhatsApp messages in parallel to all matching blood group donors
- Supports n8n Cloud Webhook (default), Meta WhatsApp Cloud API, Twilio WhatsApp, or dry_run
- Thread-safe JSON storage (data.json) with atomic slot locking

Run:
    python server.py
"""

import base64
import concurrent.futures
import functools
import gzip
import http.server
import json
import os
import queue
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_FILE = os.path.join(BASE_DIR, "data.json")
ENV_FILE = os.path.join(BASE_DIR, ".env")
LOCK = threading.Lock()
SSE_LOCK = threading.Lock()
SSE_CLIENTS = []

STATUS = {
    "ACTIVE": "Active",
    "FULFILLED": "Fulfilled",
    "CLOSED": "Closed",
}

COMPATIBLE_MAP = {
    "O-": ["O-"],
    "O+": ["O-", "O+"],
    "A-": ["O-", "A-"],
    "A+": ["O-", "O+", "A-", "A+"],
    "B-": ["O-", "B-"],
    "B+": ["O-", "O+", "B-", "B+"],
    "AB-": ["O-", "A-", "B-", "AB-"],
    "AB+": ["O-", "O+", "A-", "A+", "B-", "B+", "AB-", "AB+"],
}


def load_dotenv(path):
    if not os.path.exists(path):
        return
    with open(path, "r", encoding="utf-8") as f:
        for raw in f:
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, val = line.split("=", 1)
            key = key.strip()
            val = val.strip().strip('"').strip("'")
            if key and key not in os.environ:
                os.environ[key] = val


load_dotenv(ENV_FILE)

PORT = int(os.environ.get("PORT", "8000"))
HOST = os.environ.get("HOST", "0.0.0.0")


def normalize_wa10(val):
    digits = re.sub(r"\D", "", str(val or ""))
    if len(digits) == 12 and digits.startswith("91"):
        return digits[2:]
    if len(digits) > 10:
        return digits[-10:]
    return digits


def format_e164_in(val):
    n10 = normalize_wa10(val)
    return f"91{n10}" if len(n10) == 10 else ""


DEFAULT_N8N_WEBHOOK_URL = "https://nss72-web.app.n8n.cloud/webhook/whatsapp-webhook"


def get_n8n_url(state_cfg=None):
    if state_cfg and str(state_cfg.get("webhookUrl") or "").strip():
        return str(state_cfg["webhookUrl"]).strip()
    return os.environ.get("N8N_WEBHOOK_URL", DEFAULT_N8N_WEBHOOK_URL).strip()


def get_provider():
    p = os.environ.get("WHATSAPP_PROVIDER", "").strip().lower()
    if p in ("n8n", "meta", "twilio", "dry_run"):
        return p
    if get_n8n_url():
        return "n8n"
    if os.environ.get("META_PHONE_NUMBER_ID") and os.environ.get("META_ACCESS_TOKEN"):
        return "meta"
    if os.environ.get("TWILIO_ACCOUNT_SID") and os.environ.get("TWILIO_AUTH_TOKEN"):
        return "twilio"
    return "dry_run"


def broadcast_sse(event_type, payload):
    """Push an instant event to every connected browser/phone via Server-Sent Events."""
    msg = json.dumps({"type": event_type, "payload": payload, "ts": int(time.time() * 1000)}, ensure_ascii=False)
    dead = []
    with SSE_LOCK:
        for q in SSE_CLIENTS:
            try:
                q.put_nowait(msg)
            except Exception:
                dead.append(q)
        for q in dead:
            if q in SSE_CLIENTS:
                SSE_CLIENTS.remove(q)


def send_whatsapp_message(to_number, body_text, meta=None):
    """Send a WhatsApp message via configured provider (n8n webhook default)."""
    e164 = format_e164_in(to_number)
    if not e164:
        return {"ok": False, "to": str(to_number), "provider": get_provider(), "error": "Invalid 10-digit WhatsApp number"}

    provider = get_provider()
    meta = meta or {}

    if provider == "n8n":
        webhook_url = get_n8n_url(meta.get("waConfig"))
        if not webhook_url:
            return {"ok": False, "to": f"+{e164}", "provider": "n8n", "error": "Missing N8N_WEBHOOK_URL"}
        payload_dict = {
            "event": meta.get("event", "blood_alert_instant"),
            "app": "NSS_UNIT_72_BLOOD_APP",
            "source": "nss72-server-py",
            "to": e164,
            "phone": e164,
            "number": e164,
            "whatsapp": e164,
            "e164": f"+{e164}",
            "message": body_text,
            "text": body_text,
            "body": body_text,
            "patientOnly": True,
            "alarm": bool(meta.get("alarm", True)),
            "priority": "EMERGENCY",
            "sound": "warning_siren",
            "overrideSilent": True,
            "timestamp": datetime.now().isoformat(),
        }
        for k in ("recipientName", "bloodGroup", "requestId", "requestCode", "request"):
            if k in meta:
                payload_dict[k] = meta[k]
        payload = json.dumps(payload_dict, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            webhook_url,
            data=payload,
            headers={"Content-Type": "application/json", "User-Agent": "NSS-Unit-72-Blood-App/2.0"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=8) as resp:
                raw_resp = resp.read().decode("utf-8", errors="replace")
                return {"ok": True, "to": f"+{e164}", "provider": "n8n", "status": resp.status, "response": raw_resp[:300]}
        except urllib.error.HTTPError as e:
            err_body = e.read().decode("utf-8", errors="replace")
            return {"ok": False, "to": f"+{e164}", "provider": "n8n", "status": e.code, "error": err_body[:400]}
        except Exception as e:
            return {"ok": False, "to": f"+{e164}", "provider": "n8n", "error": str(e)}

    if provider == "meta":
        phone_id = os.environ.get("META_PHONE_NUMBER_ID", "").strip()
        token = os.environ.get("META_ACCESS_TOKEN", "").strip()
        ver = os.environ.get("META_GRAPH_VERSION", "v21.0").strip()
        if not phone_id or not token:
            return {"ok": False, "to": f"+{e164}", "provider": "meta", "error": "Missing META_PHONE_NUMBER_ID or META_ACCESS_TOKEN in .env"}
        url = f"https://graph.facebook.com/{ver}/{phone_id}/messages"
        payload = json.dumps({
            "messaging_product": "whatsapp",
            "to": e164,
            "type": "text",
            "text": {"preview_url": False, "body": body_text},
        }).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=payload,
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=8) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                return {"ok": True, "to": f"+{e164}", "provider": "meta", "response": data}
        except urllib.error.HTTPError as e:
            err_body = e.read().decode("utf-8", errors="replace")
            return {"ok": False, "to": f"+{e164}", "provider": "meta", "status": e.code, "error": err_body[:400]}
        except Exception as e:
            return {"ok": False, "to": f"+{e164}", "provider": "meta", "error": str(e)}

    if provider == "twilio":
        sid = os.environ.get("TWILIO_ACCOUNT_SID", "").strip()
        tok = os.environ.get("TWILIO_AUTH_TOKEN", "").strip()
        sender = os.environ.get("TWILIO_WHATSAPP_FROM", "whatsapp:+14155238886").strip()
        if not sid or not tok:
            return {"ok": False, "to": f"+{e164}", "provider": "twilio", "error": "Missing TWILIO_ACCOUNT_SID or TWILIO_AUTH_TOKEN in .env"}
        url = f"https://api.twilio.com/2010-04-01/Accounts/{sid}/Messages.json"
        form = urllib.parse.urlencode({
            "From": sender if sender.startswith("whatsapp:") else f"whatsapp:{sender}",
            "To": f"whatsapp:+{e164}",
            "Body": body_text,
        }).encode("utf-8")
        auth = base64.b64encode(f"{sid}:{tok}".encode("utf-8")).decode("ascii")
        req = urllib.request.Request(
            url,
            data=form,
            headers={
                "Authorization": f"Basic {auth}",
                "Content-Type": "application/x-www-form-urlencoded",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=8) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                return {"ok": True, "to": f"+{e164}", "provider": "twilio", "sid": data.get("sid")}
        except urllib.error.HTTPError as e:
            err_body = e.read().decode("utf-8", errors="replace")
            return {"ok": False, "to": f"+{e164}", "provider": "twilio", "status": e.code, "error": err_body[:400]}
        except Exception as e:
            return {"ok": False, "to": f"+{e164}", "provider": "twilio", "error": str(e)}

    print(f"\n[DRY-RUN WHATSAPP -> +{e164}]\n{body_text}\n" + "-" * 50)
    return {"ok": True, "dryRun": True, "to": f"+{e164}", "provider": "dry_run"}


def send_parallel_broadcast(donors_list, body_text, req, wa_cfg, event_name="donor_alarm_dispatch"):
    """Fire WhatsApp messages to all matching donors simultaneously for next-second delivery."""
    if not donors_list:
        return []

    def _send_one(donor):
        return send_whatsapp_message(
            donor.get("whatsapp", ""),
            body_text,
            meta={
                "event": event_name,
                "alarm": True,
                "recipientName": donor.get("name", ""),
                "bloodGroup": donor.get("group", ""),
                "requestId": req["id"],
                "requestCode": req["code"],
                "request": req,
                "waConfig": wa_cfg,
            },
        )

    max_workers = min(25, max(1, len(donors_list)))
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as pool:
        return list(pool.map(_send_one, donors_list))


def default_state():
    return {
        "waConfig": {
            "webhookUrl": DEFAULT_N8N_WEBHOOK_URL,
            "sendParallel": True,
        },
        "donors": [],
        "requests": [],
        "dailyDonations": [],
        "postDonations": [],
        "campRegs": [],
        "recycleBin": [],
    }


def read_state():
    if not os.path.exists(DATA_FILE):
        return default_state()
    try:
        with open(DATA_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            base = default_state()
            if isinstance(data, dict):
                base.update(data)
                if not isinstance(base.get("waConfig"), dict):
                    base["waConfig"] = default_state()["waConfig"]
                if not str(base["waConfig"].get("webhookUrl") or "").strip():
                    base["waConfig"]["webhookUrl"] = DEFAULT_N8N_WEBHOOK_URL
            return base
    except Exception:
        return default_state()


def write_state(state):
    tmp = DATA_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2, ensure_ascii=False)
    os.replace(tmp, DATA_FILE)


def is_donor_eligible(donor):
    last = str(donor.get("lastDonated") or "").strip()
    if not last or last == "First Time Donor":
        return True
    try:
        dt = datetime.strptime(last[:10], "%Y-%m-%d").date()
        return (date.today() - dt).days >= 90
    except Exception:
        return True


def is_req_active(req):
    return req.get("status") in (STATUS["ACTIVE"], "Accepted") and not req.get("isLocked")


def build_patient_only_msg(req):
    """Patient-details-only message — zero approval text, zero greeting clutter."""
    lines = [
        f"Patient Name: {req.get('p_name', '-')}",
        f"Age: {req.get('p_age', '-')}",
        f"Blood Group: {req.get('p_group', '-')}",
        f"Units Required: {req.get('maxSlots') or req.get('p_units') or 1}",
    ]
    if str(req.get("p_reason") or "").strip():
        lines.append(f"Reason: {req['p_reason']}")
    hosp_parts = [str(req.get("h_name") or "").strip(), str(req.get("h_address") or "").strip()]
    hosp = ", ".join(p for p in hosp_parts if p)
    if hosp:
        lines.append(f"Hospital: {hosp}")
    if str(req.get("date") or "").strip():
        lines.append(f"Date: {req['date']}")
    contact = str(req.get("r_mobile") or req.get("r_whatsapp") or "").strip()
    rname = str(req.get("r_name") or "").strip()
    if rname or contact:
        lines.append(f"Contact: {rname} ({contact})" if (rname and contact) else f"Contact: {rname or contact}")
    return "\n".join(lines)


def get_matching_donors(state, req, include_compatible=False, eligible_only=False):
    groups = COMPATIBLE_MAP.get(req["p_group"], [req["p_group"]]) if include_compatible else [req["p_group"]]
    taken = {str(a.get("roll", "")).strip().lower() for a in req.get("acceptedDonors", [])}
    seen_phones = set()
    out = []
    for d in state["donors"]:
        if d.get("group") not in groups:
            continue
        if eligible_only and not is_donor_eligible(d):
            continue
        if str(d.get("roll", "")).strip().lower() in taken:
            continue
        p10 = normalize_wa10(d.get("whatsapp") or d.get("mobile"))
        if len(p10) == 10 and p10 in seen_phones:
            continue
        if len(p10) == 10:
            seen_phones.add(p10)
        out.append(d)
    return out


class AppHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, format, *args):
        # Suppress noisy SSE/poll logs while keeping important ones readable
        if args and any(skip in str(args[0]) for skip in ("/api/events", "/api/alarm/latest")):
            return
        super().log_message(format, *args)

    def _send_json(self, code, payload):
        raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, PUT, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()
        self.wfile.write(raw)

    def _read_json(self):
        length = int(self.headers.get("Content-Length") or "0")
        if length <= 0:
            return {}
        return json.loads(self.rfile.read(length).decode("utf-8"))

    def do_OPTIONS(self):
        self._send_json(200, {"ok": True})

    def _send_gzip_file(self, filepath, content_type, cache_control="public, max-age=300"):
        with open(filepath, "rb") as f:
            raw = f.read()
        accept_enc = self.headers.get("Accept-Encoding", "")
        if "gzip" in accept_enc and len(raw) > 1024:
            payload = gzip.compress(raw, compresslevel=6)
            self.send_response(200)
            self.send_header("Content-Encoding", "gzip")
        else:
            payload = raw
            self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Cache-Control", cache_control)
        self.send_header("Vary", "Accept-Encoding")
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)

        # Serve core text/static assets gzip-compressed + cached for instant mobile loading
        req_path = parsed.path
        if req_path in ("/", "/index.html"):
            fp = os.path.join(BASE_DIR, "index.html")
            if os.path.isfile(fp):
                return self._send_gzip_file(fp, "text/html; charset=utf-8", "no-cache")
        if req_path in ("/app.js", "/styles.css", "/sw.js", "/manifest.json"):
            mime_map = {
                ".js": "application/javascript; charset=utf-8",
                ".css": "text/css; charset=utf-8",
                ".json": "application/manifest+json; charset=utf-8",
            }
            ext = os.path.splitext(req_path)[1]
            fp = os.path.join(BASE_DIR, req_path.lstrip("/"))
            if os.path.isfile(fp):
                cc = "no-cache" if req_path == "/sw.js" else "public, max-age=3600"
                return self._send_gzip_file(fp, mime_map.get(ext, "application/octet-stream"), cc)
        if req_path == "/icons/icon.svg":
            fp = os.path.join(BASE_DIR, "icons", "icon.svg")
            if os.path.isfile(fp):
                return self._send_gzip_file(fp, "image/svg+xml", "public, max-age=86400")

        if parsed.path == "/api/health":
            return self._send_json(200, {
                "ok": True,
                "mode": "instant-direct",
                "provider": get_provider(),
                "configured": get_provider() != "dry_run",
                "webhookUrl": get_n8n_url(),
            })

        if parsed.path == "/api/state":
            with LOCK:
                return self._send_json(200, read_state())

        if parsed.path == "/api/alarm/latest":
            with LOCK:
                state = read_state()
                active = [r for r in state["requests"] if is_req_active(r)]
                active.sort(key=lambda x: int(x.get("alarmDispatchedAt") or x.get("createdAt") or 0), reverse=True)
                latest = active[0] if active else None
                return self._send_json(200, {
                    "ok": True,
                    "alarm": latest,
                    "ts": int(latest.get("alarmDispatchedAt") or latest.get("createdAt") or 0) if latest else 0,
                })

        if parsed.path == "/api/events":
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.send_header("X-Accel-Buffering", "no")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()

            q = queue.Queue()
            with SSE_LOCK:
                SSE_CLIENTS.append(q)
            try:
                self.wfile.write(b": connected\n\n")
                self.wfile.flush()
                while True:
                    try:
                        data = q.get(timeout=20)
                        self.wfile.write(f"data: {data}\n\n".encode("utf-8"))
                        self.wfile.flush()
                    except queue.Empty:
                        self.wfile.write(b": ping\n\n")
                        self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
                pass
            finally:
                with SSE_LOCK:
                    if q in SSE_CLIENTS:
                        SSE_CLIENTS.remove(q)
            return

        return super().do_GET()

    def do_POST(self):
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        try:
            body = self._read_json()
        except Exception as e:
            return self._send_json(400, {"ok": False, "error": f"Invalid JSON: {e}"})

        if path in ("/api/config/webhook", "/api/config/approvers"):
            with LOCK:
                state = read_state()
                cfg = state["waConfig"]
                cfg["webhookUrl"] = str(body.get("webhookUrl") or DEFAULT_N8N_WEBHOOK_URL).strip()
                cfg["sendParallel"] = bool(body.get("sendParallel", True))
                write_state(state)
            return self._send_json(200, {"ok": True, "waConfig": cfg})

        if path == "/api/donors":
            with LOCK:
                state = read_state()
                roll = str(body.get("roll") or "").strip()
                if roll and any(str(d.get("roll") or "").strip().lower() == roll.lower() for d in state["donors"]):
                    return self._send_json(409, {"ok": False, "error": "Roll No already registered"})
                donor = dict(body)
                donor["id"] = donor.get("id") or f"d_{int(time.time() * 1000)}"
                donor["mobile"] = normalize_wa10(donor.get("mobile"))
                donor["whatsapp"] = normalize_wa10(donor.get("whatsapp") or donor.get("mobile"))
                state["donors"].append(donor)
                write_state(state)
            broadcast_sse("DONORS_UPDATED", {"count": len(state["donors"])})
            return self._send_json(201, {"ok": True, "donor": donor})

        if path == "/api/requests":
            # NO APPROVAL FLOW — immediately ACTIVE, instant SSE alarm + parallel WhatsApp send!
            include_compatible = bool(body.get("includeCompatible", False))
            eligible_only = bool(body.get("eligibleOnly", False))
            with LOCK:
                state = read_state()
                now_ms = int(time.time() * 1000)
                units = max(1, int(body.get("p_units") or body.get("maxSlots") or 1))
                req = {
                    "id": body.get("id") or f"r_{now_ms}",
                    "code": body.get("code") or f"NSS-{str(now_ms)[-4:]}",
                    "createdAt": now_ms,
                    "alarmDispatchedAt": now_ms,
                    "date": str(body.get("date") or date.today().isoformat()),
                    "p_name": str(body.get("p_name") or "").strip(),
                    "p_age": str(body.get("p_age") or "").strip(),
                    "p_group": str(body.get("p_group") or "").strip(),
                    "p_units": str(units),
                    "maxSlots": units,
                    "p_reason": str(body.get("p_reason") or "Emergency").strip(),
                    "h_name": str(body.get("h_name") or "").strip(),
                    "h_address": str(body.get("h_address") or "").strip(),
                    "r_name": str(body.get("r_name") or "").strip(),
                    "r_relation": str(body.get("r_relation") or "").strip(),
                    "r_mobile": normalize_wa10(body.get("r_mobile")),
                    "r_whatsapp": normalize_wa10(body.get("r_whatsapp") or body.get("r_mobile")),
                    "r_email": str(body.get("r_email") or "").strip(),
                    "r_work": str(body.get("r_work") or "").strip(),
                    "status": STATUS["ACTIVE"],
                    "acceptedDonors": [],
                    "isLocked": False,
                }
                state["requests"].insert(0, req)
                write_state(state)
                matched = get_matching_donors(state, req, include_compatible=include_compatible, eligible_only=eligible_only)
                wa_cfg = dict(state["waConfig"])

            patient_msg = build_patient_only_msg(req)

            # STEP 1: Push real-time SSE ALARM to ALL phones/tabs immediately (<10ms)
            broadcast_sse("BLOOD_ALARM", {
                "requestId": req["id"],
                "request": req,
                "message": patient_msg,
                "matchedCount": len(matched),
                "includeCompatible": include_compatible,
                "alarm": True,
                "sound": "warning_siren",
            })

            # STEP 2: Fire WhatsApp messages to ALL matching numbers in parallel (~1s)
            results = send_parallel_broadcast(matched, patient_msg, req, wa_cfg, event_name="donor_alarm_dispatch")
            return self._send_json(201, {
                "ok": True,
                "request": req,
                "message": patient_msg,
                "matchedCount": len(matched),
                "matchedNumbers": [f"91{normalize_wa10(d.get('whatsapp') or d.get('mobile'))}" for d in matched],
                "whatsapp": results,
            })

        m = re.fullmatch(r"/api/requests/([^/]+)/dispatch-alarm", path)
        if m:
            req_id = urllib.parse.unquote(m.group(1))
            include_compatible = bool(body.get("includeCompatible", False))
            eligible_only = bool(body.get("eligibleOnly", False))
            with LOCK:
                state = read_state()
                req = next((r for r in state["requests"] if r["id"] == req_id), None)
                if not req:
                    return self._send_json(404, {"ok": False, "error": "Request not found"})
                req["alarmDispatchedAt"] = int(time.time() * 1000)
                if req.get("status") not in (STATUS["FULFILLED"], STATUS["CLOSED"]):
                    req["status"] = STATUS["ACTIVE"]
                write_state(state)
                matched = get_matching_donors(state, req, include_compatible=include_compatible, eligible_only=eligible_only)
                wa_cfg = dict(state["waConfig"])

            patient_msg = build_patient_only_msg(req)
            broadcast_sse("BLOOD_ALARM", {
                "requestId": req["id"],
                "request": req,
                "message": patient_msg,
                "matchedCount": len(matched),
                "includeCompatible": include_compatible,
                "alarm": True,
                "sound": "warning_siren",
            })
            results = send_parallel_broadcast(matched, patient_msg, req, wa_cfg, event_name="donor_alarm_resend")
            return self._send_json(200, {
                "ok": True,
                "request": req,
                "message": patient_msg,
                "matchedCount": len(matched),
                "whatsapp": results,
            })

        m = re.fullmatch(r"/api/requests/([^/]+)/donor-accept", path)
        if m:
            req_id = urllib.parse.unquote(m.group(1))
            roll = str(body.get("roll") or "").strip()
            with LOCK:
                state = read_state()
                req = next((r for r in state["requests"] if r["id"] == req_id), None)
                if not req:
                    return self._send_json(404, {"ok": False, "error": "Request not found"})
                if req.get("isLocked") or not is_req_active(req) or len(req.get("acceptedDonors", [])) >= int(req["maxSlots"]):
                    return self._send_json(409, {"ok": False, "error": f"FULL & LOCKED — {len(req.get('acceptedDonors', []))}/{req['maxSlots']} donors already accepted"})
                donor = next((d for d in state["donors"] if str(d.get("roll") or "").strip().lower() == roll.lower()), None)
                if not donor:
                    return self._send_json(404, {"ok": False, "error": "Donor Roll No not found"})
                if not is_donor_eligible(donor):
                    return self._send_json(409, {"ok": False, "error": "Donor is still in 90-day cooldown"})
                if any(str(a.get("roll") or "").strip().lower() == roll.lower() for a in req["acceptedDonors"]):
                    return self._send_json(409, {"ok": False, "error": "Donor already accepted this request"})

                slot_number = len(req["acceptedDonors"]) + 1
                req["acceptedDonors"].append({
                    "donorId": donor.get("id"),
                    "name": donor.get("name"),
                    "roll": donor.get("roll"),
                    "group": donor.get("group"),
                    "whatsapp": donor.get("whatsapp"),
                    "mobile": donor.get("mobile"),
                    "slotNumber": slot_number,
                    "acceptedAt": int(time.time() * 1000),
                })
                just_full = len(req["acceptedDonors"]) >= int(req["maxSlots"])
                if just_full:
                    req["status"] = STATUS["FULFILLED"]
                    req["isLocked"] = True
                    req["fulfilledAt"] = int(time.time() * 1000)
                write_state(state)

            if just_full:
                broadcast_sse("REQUEST_FULFILLED", {"requestId": req["id"], "code": req["code"], "request": req})
            else:
                broadcast_sse("DONOR_ACCEPTED", {"requestId": req["id"], "slot": slot_number, "request": req})
            return self._send_json(200, {"ok": True, "request": req, "justFull": just_full})

        m = re.fullmatch(r"/api/requests/([^/]+)/close", path)
        if m:
            req_id = urllib.parse.unquote(m.group(1))
            with LOCK:
                state = read_state()
                req = next((r for r in state["requests"] if r["id"] == req_id), None)
                if not req:
                    return self._send_json(404, {"ok": False, "error": "Request not found"})
                req["status"] = STATUS["CLOSED"]
                req["isLocked"] = True
                write_state(state)
            broadcast_sse("REQUEST_FULFILLED", {"requestId": req["id"], "code": req["code"], "request": req})
            return self._send_json(200, {"ok": True, "request": req})

        if path == "/api/test-whatsapp":
            to_num = body.get("to", "")
            msg = body.get("message") or "Test alert from NSS Unit 72 Blood App (Instant Mode)."
            with LOCK:
                cfg = read_state()["waConfig"]
            res = send_whatsapp_message(to_num, msg, meta={"event": "test_webhook", "waConfig": cfg, "alarm": True})
            return self._send_json(200 if res.get("ok") else 400, res)

        return self._send_json(404, {"ok": False, "error": f"Unknown endpoint: {path}"})


def main():
    handler = functools.partial(AppHandler, directory=BASE_DIR)
    httpd = http.server.ThreadingHTTPServer((HOST, PORT), handler)
    print(f"NSS Unit 72 Blood App Server (Instant Alert Mode) running on http://localhost:{PORT}")
    print(f"Real-time SSE Alarm Stream: http://localhost:{PORT}/api/events")
    print(f"WhatsApp Provider: {get_provider()}")
    if get_provider() == "n8n":
        print(f"n8n Webhook URL: {get_n8n_url()}")
    elif get_provider() == "dry_run":
        print("NOTE: Running in DRY-RUN mode (prints exact WhatsApp messages here).")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\nServer stopped.")


if __name__ == "__main__":
    main()
