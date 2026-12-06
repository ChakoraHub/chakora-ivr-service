"""ChakoraHub IVR service: configuration, Oracle access, schemas, auth, and DAO."""
import asyncio
import base64
import binascii
import contextlib
import hmac
import json
import logging
import os
import uuid
import httpx
import websockets
from datetime import datetime
from typing import Any, Dict, List, Literal, Optional
import re
import oracledb
from fastapi import FastAPI, Header, HTTPException, Request, WebSocket, WebSocketDisconnect
from pydantic import BaseModel, Field

try:
    from dotenv import load_dotenv

    load_dotenv(os.path.join(os.path.dirname(__file__), ".env"))
except ImportError:
    pass

oracledb.defaults.fetch_lobs = False
log = logging.getLogger("ivr.service")


def _int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, default))
    except (TypeError, ValueError):
        return default


def _csv(name: str) -> tuple:
    return tuple(value.strip() for value in os.getenv(name, "").split(",") if value.strip())


class Settings:
    app_name = "ChakoraHub IVR Service"
    port = _int("IVR_PORT", 8030)
    timezone = os.getenv("IVR_TIMEZONE", "Asia/Kolkata")
    public_base_url = os.getenv("IVR_PUBLIC_BASE_URL", "").rstrip("/")

    ora_user = os.getenv("IVR_ORA_USER", "")
    ora_password = os.getenv("IVR_ORA_PASSWORD", "")
    ora_dsn = os.getenv("IVR_ORA_DSN", "")
    ora_schema = os.getenv("IVR_ORA_SCHEMA", "CHAKORA")
    ora_pool_min = _int("IVR_ORA_POOL_MIN", 2)
    ora_pool_max = _int("IVR_ORA_POOL_MAX", 10)

    exotel_sid = os.getenv("EXOTEL_SID", "")
    exotel_api_key = os.getenv("EXOTEL_API_KEY", "")
    exotel_api_token = os.getenv("EXOTEL_API_TOKEN", "")
    exotel_subdomain = os.getenv("EXOTEL_SUBDOMAIN", "api.exotel.com")
    exotel_caller_id = os.getenv("EXOTEL_CALLER_ID", "")
    fallback_number = os.getenv("IVR_FALLBACK_NUMBER", "")

    internal_key = os.getenv("IVR_INTERNAL_KEY", "")
    webhook_token = os.getenv("IVR_WEBHOOK_TOKEN", "")
    webhook_allowed_ips = _csv("IVR_WEBHOOK_ALLOWED_IPS")

    ticket_service_url = os.getenv("TICKET_SERVICE_URL", "http://127.0.0.1:8010").rstrip("/")
    ticket_create_path = os.getenv("TICKET_CREATE_PATH", "/tickets")
    ticket_service_key = os.getenv("TICKET_SERVICE_KEY", "")


settings = Settings()


_pool: Optional[oracledb.ConnectionPool] = None


def init_pool() -> None:
    global _pool
    if _pool is not None:
        return
    _pool = oracledb.create_pool(
        user=settings.ora_user,
        password=settings.ora_password,
        dsn=settings.ora_dsn,
        min=settings.ora_pool_min,
        max=settings.ora_pool_max,
        increment=1,
    )
    log.info("Oracle pool created (min=%s max=%s)", settings.ora_pool_min, settings.ora_pool_max)


def close_pool() -> None:
    global _pool
    if _pool is not None:
        _pool.close()
        _pool = None


@contextlib.contextmanager
def get_conn():
    if _pool is None:
        init_pool()
    conn = _pool.acquire()
    try:
        yield conn
    finally:
        _pool.release(conn)


def _rows_to_dicts(cur) -> List[Dict[str, Any]]:
    columns = [description[0].lower() for description in cur.description]
    return [dict(zip(columns, row)) for row in cur.fetchall()]


def fetch_all(sql: str, params: Optional[dict] = None) -> List[Dict[str, Any]]:
    with get_conn() as conn:
        cur = conn.cursor()
        cur.execute(sql, params or {})
        return _rows_to_dicts(cur)


def fetch_one(sql: str, params: Optional[dict] = None) -> Optional[Dict[str, Any]]:
    rows = fetch_all(sql, params)
    return rows[0] if rows else None


def execute(sql: str, params: Optional[dict] = None) -> int:
    with get_conn() as conn:
        cur = conn.cursor()
        cur.execute(sql, params or {})
        conn.commit()
        return cur.rowcount


def insert_returning_id(sql: str, params: dict) -> int:
    with get_conn() as conn:
        cur = conn.cursor()
        result_id = cur.var(int)
        cur.execute(sql, {**params, "rid": result_id})
        conn.commit()
        return int(result_id.getvalue()[0])


def ping() -> bool:
    row = fetch_one("SELECT 1 AS OK FROM dual")
    return bool(row and row["ok"] == 1)


class MenuItemIn(BaseModel):
    digit: str = Field(min_length=1, max_length=2)
    label: str = Field(min_length=1, max_length=100)
    action_type: Literal["CONNECT_DEPT", "CALLBACK", "LANDLINE"]
    department_code: Optional[str] = Field(default=None, max_length=30)
    prompt_text: Optional[str] = Field(default=None, max_length=500)
    auto_ticket: bool = False
    is_active: bool = True


class AgentIn(BaseModel):
    department_code: str = Field(min_length=1, max_length=30)
    employee_id: str = Field(min_length=1, max_length=30)
    agent_name: Optional[str] = Field(default=None, max_length=100)
    phone_number: str = Field(min_length=5, max_length=20)
    channel: Literal["MOBILE", "LANDLINE"] = "MOBILE"
    priority: int = Field(default=1, ge=1, le=999)
    is_active: bool = True


class AvailabilityIn(BaseModel):
    status: Literal["AVAILABLE", "BUSY", "OFFLINE"]


class HourSlot(BaseModel):
    day_of_week: int = Field(ge=1, le=7)
    open_time: str = Field(pattern=r"^([01]\d|2[0-3]):[0-5]\d$")
    close_time: str = Field(pattern=r"^([01]\d|2[0-3]):[0-5]\d$")


class HoursIn(BaseModel):
    slots: List[HourSlot]


class OutboundCallIn(BaseModel):
    agent_number: str = Field(min_length=5, max_length=20)
    customer_number: str = Field(min_length=5, max_length=20)
    department_code: Optional[str] = None
    employee_id: Optional[str] = None
    ticket_id: Optional[str] = None


class CallbackUpdateIn(BaseModel):
    status: Literal["PENDING", "IN_PROGRESS", "DONE", "CANCELLED"]
    notes: Optional[str] = Field(default=None, max_length=500)
    assigned_employee_id: Optional[str] = None


def _eq(left: str, right: str) -> bool:
    return hmac.compare_digest(left.encode(), right.encode())


def require_internal_key(x_internal_key: str = Header(default="")) -> None:
    if not settings.internal_key or not _eq(x_internal_key, settings.internal_key):
        raise HTTPException(status_code=401, detail="Invalid internal key")


def _client_ip(request: Request) -> str:
    forwarded = request.headers.get("x-forwarded-for")
    if forwarded:
        return forwarded.split(",")[0].strip()
    return request.client.host if request.client else ""


def require_webhook_auth(request: Request) -> None:
    token = request.query_params.get("token", "")
    if not settings.webhook_token or not _eq(token, settings.webhook_token):
        raise HTTPException(status_code=401, detail="Invalid webhook token")
    if settings.webhook_allowed_ips and _client_ip(request) not in settings.webhook_allowed_ips:
        raise HTTPException(status_code=403, detail="IP not allowed")


def _t(name: str) -> str:
    return f"{settings.ora_schema}.{name}"


def _b(value: bool) -> int:
    return 1 if value else 0


CALL_UPDATABLE = {
    "status", "selected_digit", "action_type", "department_code",
    "answered_by_number", "answered_by_employee_id", "ticket_id",
    "started_at", "ended_at", "duration_sec", "recording_url",
}


def upsert_call(call_sid: str, direction: Optional[str], caller: Optional[str],
                called: Optional[str], flow_id: Optional[str],
                started_at: Optional[datetime]) -> None:
    sql = f"""
    MERGE INTO {_t('IVR_CALLS')} t
    USING (SELECT :call_sid AS CALL_SID, :direction AS DIRECTION, :caller AS CALLER_NUMBER,
                  :called AS CALLED_NUMBER, :flow_id AS EXOTEL_FLOW_ID, :started_at AS STARTED_AT
           FROM dual) s
    ON (t.CALL_SID = s.CALL_SID)
    WHEN MATCHED THEN UPDATE SET t.UPDATED_AT = SYSTIMESTAMP
    WHEN NOT MATCHED THEN INSERT
        (CALL_SID, DIRECTION, CALLER_NUMBER, CALLED_NUMBER, EXOTEL_FLOW_ID, STATUS, STARTED_AT)
        VALUES (s.CALL_SID, s.DIRECTION, s.CALLER_NUMBER, s.CALLED_NUMBER, s.EXOTEL_FLOW_ID,
                'INITIATED', s.STARTED_AT)
    """
    try:
        execute(sql, {
            "call_sid": call_sid, "direction": direction, "caller": caller,
            "called": called, "flow_id": flow_id, "started_at": started_at,
        })
    except oracledb.IntegrityError:
        log.debug("IVR_CALLS race on %s ignored", call_sid)


def update_call(call_sid: str, **fields: Any) -> int:
    columns = {key: value for key, value in fields.items() if key in CALL_UPDATABLE}
    if not columns:
        return 0
    sets = ", ".join(f"{key.upper()} = :{key}" for key in columns)
    return execute(
        f"UPDATE {_t('IVR_CALLS')} SET {sets}, UPDATED_AT = SYSTIMESTAMP WHERE CALL_SID = :call_sid",
        {**columns, "call_sid": call_sid},
    )


def get_call(call_sid: str) -> Optional[Dict[str, Any]]:
    return fetch_one(f"SELECT * FROM {_t('IVR_CALLS')} WHERE CALL_SID = :sid", {"sid": call_sid})


def list_calls(status: Optional[str] = None, dept: Optional[str] = None,
               caller: Optional[str] = None, date_from=None, date_to=None,
               limit: int = 50, offset: int = 0) -> Dict[str, Any]:
    where, params = ["1=1"], {}
    if status:
        where.append("STATUS = :status")
        params["status"] = status.upper()
    if dept:
        where.append("DEPARTMENT_CODE = :dept")
        params["dept"] = dept.upper()
    if caller:
        where.append("CALLER_NUMBER LIKE :caller")
        params["caller"] = f"%{caller}%"
    if date_from:
        where.append("STARTED_AT >= :date_from")
        params["date_from"] = date_from
    if date_to:
        where.append("STARTED_AT < :date_to")
        params["date_to"] = date_to
    clause = " AND ".join(where)
    total = fetch_one(f"SELECT COUNT(*) AS CNT FROM {_t('IVR_CALLS')} WHERE {clause}", params)["cnt"]
    items = fetch_all(
        f"""SELECT * FROM {_t('IVR_CALLS')} WHERE {clause}
            ORDER BY STARTED_AT DESC NULLS LAST, CALL_ID DESC
            OFFSET :off ROWS FETCH NEXT :lim ROWS ONLY""",
        {**params, "off": offset, "lim": limit},
    )
    return {"total": total, "limit": limit, "offset": offset, "items": items}


def call_stats(days: int = 7) -> Dict[str, Any]:
    by_dept_status = fetch_all(
        f"""SELECT NVL(DEPARTMENT_CODE,'-') AS DEPARTMENT_CODE, STATUS, COUNT(*) AS CNT,
                   NVL(ROUND(AVG(DURATION_SEC)),0) AS AVG_DURATION_SEC
            FROM {_t('IVR_CALLS')}
            WHERE STARTED_AT >= SYSTIMESTAMP - NUMTODSINTERVAL(:days, 'DAY')
            GROUP BY DEPARTMENT_CODE, STATUS ORDER BY DEPARTMENT_CODE, STATUS""",
        {"days": days},
    )
    per_day = fetch_all(
        f"""SELECT TO_CHAR(TRUNC(STARTED_AT), 'YYYY-MM-DD') AS DAY, COUNT(*) AS CNT
            FROM {_t('IVR_CALLS')}
            WHERE STARTED_AT >= SYSTIMESTAMP - NUMTODSINTERVAL(:days, 'DAY')
            GROUP BY TRUNC(STARTED_AT) ORDER BY TRUNC(STARTED_AT)""",
        {"days": days},
    )
    return {"days": days, "by_department_status": by_dept_status, "per_day": per_day}


def add_event(call_sid: str, event_type: str, payload: Optional[dict] = None) -> None:
    execute(
        f"""INSERT INTO {_t('IVR_CALL_EVENTS')} (CALL_SID, EVENT_TYPE, PAYLOAD)
            VALUES (:sid, :etype, :payload)""",
        {"sid": call_sid, "etype": event_type,
         "payload": json.dumps(payload or {}, default=str)},
    )


def get_events(call_sid: str) -> List[Dict[str, Any]]:
    return fetch_all(
        f"""SELECT EVENT_ID, EVENT_TYPE, PAYLOAD, CREATED_AT FROM {_t('IVR_CALL_EVENTS')}
            WHERE CALL_SID = :sid ORDER BY CREATED_AT, EVENT_ID""",
        {"sid": call_sid},
    )


def list_menu(active_only: bool = False) -> List[Dict[str, Any]]:
    clause = "WHERE IS_ACTIVE = 1" if active_only else ""
    return fetch_all(f"SELECT * FROM {_t('IVR_MENU_CONFIG')} {clause} ORDER BY DIGIT")


def get_menu_item(digit: str) -> Optional[Dict[str, Any]]:
    return fetch_one(
        f"SELECT * FROM {_t('IVR_MENU_CONFIG')} WHERE DIGIT = :d AND IS_ACTIVE = 1", {"d": digit}
    )


def upsert_menu(item: MenuItemIn) -> None:
    execute(
        f"""
        MERGE INTO {_t('IVR_MENU_CONFIG')} t
        USING (SELECT :digit AS DIGIT, :label AS LABEL, :action_type AS ACTION_TYPE,
                      :dept AS DEPARTMENT_CODE, :prompt AS PROMPT_TEXT,
                      :auto_ticket AS AUTO_TICKET, :is_active AS IS_ACTIVE FROM dual) s
        ON (t.DIGIT = s.DIGIT)
        WHEN MATCHED THEN UPDATE SET t.LABEL = s.LABEL, t.ACTION_TYPE = s.ACTION_TYPE,
             t.DEPARTMENT_CODE = s.DEPARTMENT_CODE, t.PROMPT_TEXT = s.PROMPT_TEXT,
             t.AUTO_TICKET = s.AUTO_TICKET, t.IS_ACTIVE = s.IS_ACTIVE, t.UPDATED_AT = SYSTIMESTAMP
        WHEN NOT MATCHED THEN INSERT
             (DIGIT, LABEL, ACTION_TYPE, DEPARTMENT_CODE, PROMPT_TEXT, AUTO_TICKET, IS_ACTIVE)
             VALUES (s.DIGIT, s.LABEL, s.ACTION_TYPE, s.DEPARTMENT_CODE, s.PROMPT_TEXT,
                     s.AUTO_TICKET, s.IS_ACTIVE)
        """,
        {
            "digit": item.digit, "label": item.label, "action_type": item.action_type,
            "dept": item.department_code.upper() if item.department_code else None,
            "prompt": item.prompt_text, "auto_ticket": _b(item.auto_ticket),
            "is_active": _b(item.is_active),
        },
    )


def delete_menu(digit: str) -> int:
    return execute(f"DELETE FROM {_t('IVR_MENU_CONFIG')} WHERE DIGIT = :d", {"d": digit})


def list_agents(dept: Optional[str] = None) -> List[Dict[str, Any]]:
    clause, params = "", {}
    if dept:
        clause, params = "WHERE m.DEPARTMENT_CODE = :dept", {"dept": dept.upper()}
    return fetch_all(
        f"""SELECT m.*, NVL(a.STATUS, 'AVAILABLE') AS AVAILABILITY
            FROM {_t('IVR_DEPT_AGENT_MAP')} m
            LEFT JOIN {_t('IVR_AGENT_AVAILABILITY')} a ON a.EMPLOYEE_ID = m.EMPLOYEE_ID
            {clause} ORDER BY m.DEPARTMENT_CODE, m.PRIORITY, m.MAP_ID""",
        params,
    )



def get_routable_agents(
    dept: str,
    limit: int = 5,
    channel: Optional[str] = None,
) -> List[Dict[str, Any]]:
    channel_clause = "AND m.CHANNEL = :channel" if channel else ""

    params = {
        "dept": dept.upper(),
        "lim": limit,
    }
    if channel:
        params["channel"] = channel.upper()

    return fetch_all(
        f"""
        SELECT m.EMPLOYEE_ID, m.AGENT_NAME, m.PHONE_NUMBER,
               m.CHANNEL, m.PRIORITY
        FROM {_t('IVR_DEPT_AGENT_MAP')} m
        LEFT JOIN {_t('IVR_AGENT_AVAILABILITY')} a
          ON a.EMPLOYEE_ID = m.EMPLOYEE_ID
        WHERE m.DEPARTMENT_CODE = :dept
          AND m.IS_ACTIVE = 1
          AND NVL(a.STATUS, 'AVAILABLE') = 'AVAILABLE'
          {channel_clause}
        ORDER BY m.PRIORITY, m.MAP_ID
        FETCH FIRST :lim ROWS ONLY
        """,
        params,
    )



def upsert_agent(agent: AgentIn) -> None:
    execute(
        f"""
        MERGE INTO {_t('IVR_DEPT_AGENT_MAP')} t
        USING (SELECT :dept AS DEPARTMENT_CODE, :phone AS PHONE_NUMBER, :emp AS EMPLOYEE_ID,
                      :name AS AGENT_NAME, :channel AS CHANNEL, :priority AS PRIORITY,
                      :is_active AS IS_ACTIVE FROM dual) s
        ON (t.DEPARTMENT_CODE = s.DEPARTMENT_CODE AND t.PHONE_NUMBER = s.PHONE_NUMBER)
        WHEN MATCHED THEN UPDATE SET t.EMPLOYEE_ID = s.EMPLOYEE_ID, t.AGENT_NAME = s.AGENT_NAME,
             t.CHANNEL = s.CHANNEL, t.PRIORITY = s.PRIORITY, t.IS_ACTIVE = s.IS_ACTIVE,
             t.UPDATED_AT = SYSTIMESTAMP
        WHEN NOT MATCHED THEN INSERT
             (DEPARTMENT_CODE, EMPLOYEE_ID, AGENT_NAME, PHONE_NUMBER, CHANNEL, PRIORITY, IS_ACTIVE)
             VALUES (s.DEPARTMENT_CODE, s.EMPLOYEE_ID, s.AGENT_NAME, s.PHONE_NUMBER, s.CHANNEL,
                     s.PRIORITY, s.IS_ACTIVE)
        """,
        {
            "dept": agent.department_code.upper(), "phone": agent.phone_number,
            "emp": agent.employee_id, "name": agent.agent_name, "channel": agent.channel,
            "priority": agent.priority, "is_active": _b(agent.is_active),
        },
    )


def delete_agent(map_id: int) -> int:
    return execute(f"DELETE FROM {_t('IVR_DEPT_AGENT_MAP')} WHERE MAP_ID = :id", {"id": map_id})


def set_availability(employee_id: str, status: str) -> None:
    execute(
        f"""
        MERGE INTO {_t('IVR_AGENT_AVAILABILITY')} t
        USING (SELECT :emp AS EMPLOYEE_ID, :status AS STATUS FROM dual) s
        ON (t.EMPLOYEE_ID = s.EMPLOYEE_ID)
        WHEN MATCHED THEN UPDATE SET t.STATUS = s.STATUS, t.UPDATED_AT = SYSTIMESTAMP
        WHEN NOT MATCHED THEN INSERT (EMPLOYEE_ID, STATUS) VALUES (s.EMPLOYEE_ID, s.STATUS)
        """,
        {"emp": employee_id, "status": status},
    )


def get_hours(dept: str) -> List[Dict[str, Any]]:
    return fetch_all(
        f"""SELECT DAY_OF_WEEK, OPEN_TIME, CLOSE_TIME FROM {_t('IVR_BUSINESS_HOURS')}
            WHERE DEPARTMENT_CODE = :dept ORDER BY DAY_OF_WEEK""",
        {"dept": dept.upper()},
    )


def replace_hours(dept: str, slots: list) -> None:
    dept = dept.upper()
    with get_conn() as conn:
        cur = conn.cursor()
        cur.execute(f"DELETE FROM {_t('IVR_BUSINESS_HOURS')} WHERE DEPARTMENT_CODE = :d", {"d": dept})
        for slot in slots:
            cur.execute(
                f"""INSERT INTO {_t('IVR_BUSINESS_HOURS')}
                    (DEPARTMENT_CODE, DAY_OF_WEEK, OPEN_TIME, CLOSE_TIME)
                    VALUES (:d, :dow, :o, :c)""",
                {"d": dept, "dow": slot.day_of_week,
                 "o": slot.open_time, "c": slot.close_time},
            )
        conn.commit()


def create_callback(call_sid: Optional[str], phone: str, dept: Optional[str]) -> int:
    return insert_returning_id(
        f"""INSERT INTO {_t('IVR_CALLBACK_REQUESTS')} (CALL_SID, PHONE_NUMBER, DEPARTMENT_CODE)
            VALUES (:sid, :phone, :dept) RETURNING REQUEST_ID INTO :rid""",
        {"sid": call_sid, "phone": phone, "dept": dept.upper() if dept else None},
    )


def list_callbacks(status: Optional[str] = None, dept: Optional[str] = None,
                   limit: int = 100) -> List[Dict[str, Any]]:
    where, params = ["1=1"], {"lim": limit}
    if status:
        where.append("STATUS = :status")
        params["status"] = status.upper()
    if dept:
        where.append("DEPARTMENT_CODE = :dept")
        params["dept"] = dept.upper()
    return fetch_all(
        f"""SELECT * FROM {_t('IVR_CALLBACK_REQUESTS')} WHERE {' AND '.join(where)}
            ORDER BY REQUESTED_AT DESC FETCH FIRST :lim ROWS ONLY""",
        params,
    )


def update_callback(request_id: int, status: str, notes: Optional[str],
                    employee_id: Optional[str]) -> int:
    return execute(
        f"""UPDATE {_t('IVR_CALLBACK_REQUESTS')}
            SET STATUS = :status,
                NOTES = NVL(:notes, NOTES),
                ASSIGNED_EMPLOYEE_ID = NVL(:emp, ASSIGNED_EMPLOYEE_ID),
                COMPLETED_AT = CASE WHEN :status2 IN ('DONE','CANCELLED') THEN SYSTIMESTAMP ELSE NULL END
            WHERE REQUEST_ID = :id""",
        {"status": status, "status2": status, "notes": notes,
         "emp": employee_id, "id": request_id},
    )


def normalize_exotel_number(value: str) -> str:
    """Convert a stored Indian phone number to E.164 format."""
    value = (value or "").strip().strip('"').strip("'")
    digits = re.sub(r"\D", "", value)

    if value.startswith("+") and 8 <= len(digits) <= 15:
        return "+" + digits

    if digits.startswith("0091") and len(digits) == 14:
        return "+" + digits[2:]

    if digits.startswith("91") and len(digits) == 12:
        return "+" + digits

    if digits.startswith("0") and len(digits) == 11:
        return "+91" + digits[1:]

    if len(digits) == 10:
        return "+91" + digits

    raise ValueError("Destination number is not a valid E.164 number")


def connect_response(numbers: list[str]) -> dict:
    """Return the response expected by standard Programmable Connect."""
    if not numbers:
        raise HTTPException(
            status_code=503,
            detail="No valid destination number available",
        )

    return {
        "fetch_after_attempt": False,
        "destination": {
            "numbers": numbers,
        },
    }

app = FastAPI(title=settings.app_name)

@app.get("/exotel/connect")
def exotel_connect(request: Request):
    # Configure IVR_WEBHOOK_TOKEN in .env and include it in
    # the Primary URL configured in Exotel.
    require_webhook_auth(request)

    params = dict(request.query_params)

    call_sid = (params.get("CallSid") or "").strip()
    caller = params.get("CallFrom") or params.get("From")
    called = params.get("CallTo") or params.get("To")
    direction = params.get("Direction")
    flow_id = params.get("flow_id") or params.get("FlowId")

    # Exotel may surround the selected digit with double quotes.
    digit = (
        params.get("digits")
        or params.get("Digits")
        or ""
    ).strip().strip('"').strip("'")

    if not call_sid:
        raise HTTPException(
            status_code=400,
            detail="Exotel CallSid is missing",
        )

    # Record the call and request event. A logging failure should
    # not prevent routing if the routing data is still available.
    try:
        upsert_call(
            call_sid=call_sid,
            direction=direction,
            caller=caller,
            called=called,
            flow_id=flow_id,
            started_at=None,
        )
        add_event(
            call_sid,
            "PROGRAMMABLE_CONNECT_REQUEST",
            {
                "digit": digit,
                "direction": direction,
                "flow_id": flow_id,
            },
        )
    except Exception:
        log.exception("Unable to record Connect request: %s", call_sid)

    try:
        if not digit:
            raise HTTPException(
                status_code=422,
                detail="No IVR digit received; check the Exotel flow",
            )

        menu_item = get_menu_item(digit)

        if not menu_item:
            raise HTTPException(
                status_code=422,
                detail=f"No active IVR menu item for digit {digit}",
            )

        action_type = (menu_item.get("action_type") or "").upper()
        department = menu_item.get("department_code")

        # CALLBACK requires a separate callback-handling flow.
        # Do not silently treat it as an ordinary agent connection.
        if action_type == "CALLBACK":
            raise HTTPException(
                status_code=422,
                detail="CALLBACK must be handled by a separate flow branch",
            )

        if action_type not in ("CONNECT_DEPT", "LANDLINE"):
            raise HTTPException(
                status_code=422,
                detail=f"Unsupported IVR action: {action_type}",
            )

        if not department:
            raise HTTPException(
                status_code=422,
                detail="Menu item has no department configured",
            )

        agents = get_routable_agents(
            department,
            channel="LANDLINE" if action_type == "LANDLINE" else None,
        )

        # For a LANDLINE menu action, only use agents configured
        # with CHANNEL='LANDLINE'.
        if action_type == "LANDLINE":
            agents = [
                agent for agent in agents
                if (agent.get("channel") or "").upper() == "LANDLINE"
            ]

        destinations = []
        for agent in agents:
            try:
                number = normalize_exotel_number(
                    agent.get("phone_number") or ""
                )
                if number not in destinations:
                    destinations.append(number)
            except ValueError:
                log.warning(
                    "Invalid agent destination; employee_id=%s",
                    agent.get("employee_id"),
                )

        # Use the configured fallback number if no available,
        # valid agent number was found.
        if not destinations and settings.fallback_number:
            destinations = [
                normalize_exotel_number(settings.fallback_number)
            ]

        response = connect_response(destinations)

        try:
            update_call(
                call_sid,
                selected_digit=digit,
                action_type=action_type,
                department_code=department,
                status="ROUTING",
            )
            add_event(
                call_sid,
                "PROGRAMMABLE_CONNECT_ROUTED",
                {
                    "digit": digit,
                    "department": department,
                    "destinations": destinations,
                },
            )
        except Exception:
            log.exception("Unable to record routing result: %s", call_sid)

        return response

    except HTTPException:
        raise
    except Exception:
        log.exception("Programmable Connect failed: %s", call_sid)
        raise HTTPException(
            status_code=503,
            detail="Unable to determine IVR destination",
        )

@app.get("/exotel/connect-fallback")
def exotel_connect_fallback(request: Request):
    require_webhook_auth(request)

    if not settings.fallback_number:
        raise HTTPException(
            status_code=503,
            detail="Fallback number is not configured",
        )

    try:
        number = normalize_exotel_number(settings.fallback_number)
        return connect_response([number])
    except ValueError:
        log.exception("Invalid IVR_FALLBACK_NUMBER")
        raise HTTPException(
            status_code=503,
            detail="Invalid fallback destination",
        )

@app.get("/health")
def health():
    return {
        "status": "ok",
        "service": settings.app_name
    }


@app.get("/health/db")
def health_db():
    try:
        connected = ping()
        if not connected:
            raise HTTPException(
                status_code=503,
                detail="Oracle health check failed"
            )
        return {
            "status": "ok",
            "oracle": "connected"
        }
    except HTTPException:
        raise
    except Exception:
        log.exception("Oracle health check failed")
        raise HTTPException(
            status_code=503,
            detail="Unable to connect to Oracle"
        )


@app.get("/test/menu")
def test_menu():
    try:
        return {"items": list_menu(active_only=True)}
    except Exception:
        log.exception("Unable to read IVR menu configuration")
        raise HTTPException(
            status_code=503,
            detail="Unable to read IVR menu configuration"
        )

# ==========================================================
# EXOTEL BIDIRECTIONAL MEDIA — CONTROLLED AUDIO ECHO TEST
# ==========================================================

_media_slots = asyncio.Semaphore(5)
_MEDIA_CHUNK_BYTES = 3200  # 200 ms at 8 kHz, mono, signed 16-bit PCM
_MEDIA_MAX_MESSAGE = 65536


async def _receive_media_event(ws: WebSocket, timeout: float) -> dict:
    raw = await asyncio.wait_for(ws.receive_text(), timeout=timeout)
    if len(raw) > _MEDIA_MAX_MESSAGE:
        raise ValueError("Media message too large")
    event = json.loads(raw)
    if not isinstance(event, dict):
        raise ValueError("Expected JSON object")
    return event


@app.websocket("/exotel/media")
async def exotel_media(ws: WebSocket):
    """Echo PCM audio; no recording, database writes or SIP calls."""
    expected = os.getenv("IVR_MEDIA_TOKEN", "").strip()
    if not expected:
        await ws.close(code=1008)
        return

    # Support both the existing query-forwarding proxy and a proxy
    # that authenticates Exotel and forwards an internal header.
    supplied = ws.headers.get("X-IVR-Media-Token", "") or ws.query_params.get("token", "")
    if supplied and not _eq(supplied, expected):
        await ws.close(code=1008)
        return
    authenticated = bool(supplied)

    if _media_slots.locked():
        await ws.close(code=1013)
        return
    await _media_slots.acquire()
    accepted = False
    close_code = 1000
    stream_sid = None
    packets = 0
    sent = 0
    pending = bytearray()
    loop = asyncio.get_running_loop()
    start_deadline = loop.time() + 10
    session_deadline = loop.time() + 3600

    try:
        await ws.accept()
        accepted = True
        # Do not process any audio until a valid start event arrives.
        while stream_sid is None:
            remaining = start_deadline - loop.time()
            if remaining <= 0:
                raise asyncio.TimeoutError()
            event = await _receive_media_event(ws, remaining)
            kind = event.get("event")
            if kind == "connected":
                continue
            if kind != "start":
                close_code = 1008
                return
            start = event.get("start")
            if not isinstance(start, dict):
                raise ValueError("Invalid start event")
            if not authenticated:
                custom = start.get("custom_parameters") or {}
                token = custom.get("token", "") if isinstance(custom, dict) else ""
                if not isinstance(token, str) or not _eq(token, expected):
                    close_code = 1008
                    return
            candidate = event.get("stream_sid") or start.get("stream_sid")
            fmt = start.get("media_format") or {}
            if not isinstance(candidate, str) or not candidate or len(candidate) > 256:
                raise ValueError("Invalid stream identifier")
            if not isinstance(fmt, dict) or str(fmt.get("sample_rate", 8000)) != "8000":
                close_code = 1003
                return
            stream_sid = candidate
            log.info("IVR echo stream started (8 kHz)")

        if os.getenv("IVR_MEDIA_MODE", "echo").lower() == "bridge":
            await bridge_to_asterisk(ws, stream_sid)
            return

        while True:
            remaining = session_deadline - loop.time()
            if remaining <= 0:
                break
            event = await _receive_media_event(ws, min(60, remaining))
            kind = event.get("event")
            if event.get("stream_sid") not in (None, stream_sid):
                close_code = 1008
                break
            if kind == "stop":
                break
            if kind in ("dtmf", "mark", "clear"):
                continue
            if kind != "media":
                continue
            media = event.get("media")
            if not isinstance(media, dict) or not isinstance(media.get("payload"), str):
                raise ValueError("Invalid media event")
            audio = base64.b64decode(media["payload"], validate=True)
            if len(audio) % 2:
                raise ValueError("Incomplete PCM sample")
            if not audio:
                continue
            packets += 1
            pending.extend(audio)
            while len(pending) >= _MEDIA_CHUNK_BYTES:
                chunk = bytes(pending[:_MEDIA_CHUNK_BYTES])
                del pending[:_MEDIA_CHUNK_BYTES]
                await asyncio.wait_for(ws.send_json({
                    "event": "media",
                    "stream_sid": stream_sid,
                    "media": {"payload": base64.b64encode(chunk).decode("ascii")},
                }), timeout=10)
                sent += 1
            if packets == 1 or packets % 100 == 0:
                log.info("IVR echo packets received=%s chunks sent=%s", packets, sent)

    except WebSocketDisconnect:
        pass
    except asyncio.TimeoutError:
        close_code = 1008 if stream_sid is None else 1000
        log.info("IVR echo stream timed out")
    except (ValueError, TypeError, KeyError, binascii.Error):
        close_code = 1007
        log.warning("Invalid IVR media message")
    except Exception as exc:
        close_code = 1011
        log.warning("IVR media error: %s", type(exc).__name__)
    finally:
        try:
            if accepted:
                await ws.close(code=close_code)
        except Exception:
            pass
        finally:
            _media_slots.release()
        log.info("IVR echo closed: received=%s sent=%s", packets, sent)


# ==========================================================
# EXOTEL - ASTERISK - GRANDSTREAM AUDIO BRIDGE
# ==========================================================

_asterisk_lock = asyncio.Lock()


async def bridge_to_asterisk(ws: WebSocket, stream_sid: str):

    if _asterisk_lock.locked():
        log.warning("Beetel extension is busy")
        return

    async with _asterisk_lock:

        ari_url = os.getenv(
            "ASTERISK_ARI_URL",
            "http://127.0.0.1:8088/ari"
        ).rstrip("/")

        username = os.getenv("ASTERISK_ARI_USERNAME", "")
        password = os.getenv("ASTERISK_ARI_PASSWORD", "")

        endpoint = os.getenv(
            "ASTERISK_ENDPOINT", "PJSIP/101"
        )

        ring_timeout = int(
            os.getenv("ASTERISK_RING_TIMEOUT", "30")
        )

        if not username or not password:
            raise ValueError("Missing ARI credentials")

        call_id = uuid.uuid4().hex

        stasis_app = (
            os.getenv("ASTERISK_STASIS_APP", "chakora-ivr")
            + "-" + call_id
        )

        phone_id = "phone-" + call_id
        media_id = "media-" + call_id
        bridge_id = "bridge-" + call_id

        ws_base = ari_url.replace(
            "http://", "ws://", 1
        ).replace("https://", "wss://", 1)

        auth_value = base64.b64encode(
            f"{username}:{password}".encode()
        ).decode()

        headers = {
            "Authorization": f"Basic {auth_value}"
        }

        answered = asyncio.Event()
        media_ready = asyncio.Event()
        stopped = asyncio.Event()
        flow_ready = asyncio.Event()
        flow_ready.set()

        media_socket = None
        tasks = []

        async with httpx.AsyncClient(
            base_url=ari_url + "/",
            auth=(username, password),
            timeout=10,
            trust_env=False
        ) as client:

            async def ari(method, path, **params):

                response = await client.request(
                    method,
                    path.lstrip("/"),
                    params=params
                )

                if response.is_error:
                    log.warning(
                        "ARI %s %s failed: HTTP %s",
                        method,
                        path,
                        response.status_code
                    )

                response.raise_for_status()

                if response.content:
                    return response.json()

                return {}

            async def watch_ari(events):

                try:
                    async for raw in events:

                        event = json.loads(raw)
                        kind = event.get("type")
                        channel = event.get("channel") or {}
                        channel_id = channel.get("id")

                        if kind == "StasisStart":

                            if channel_id == phone_id:
                                if channel.get("state") == "Up":
                                    answered.set()

                            elif channel_id == media_id:
                                media_ready.set()

                        elif kind == "ChannelStateChange":

                            if (
                                channel_id == phone_id
                                and channel.get("state") == "Up"
                            ):
                                answered.set()

                        elif kind in (
                            "StasisEnd",
                            "ChannelDestroyed"
                        ):
                            if channel_id in (phone_id, media_id):
                                stopped.set()
                                return

                finally:
                    stopped.set()

            async def exotel_to_asterisk():

                pending = bytearray()

                try:
                    while not stopped.is_set():

                        event = await _receive_media_event(
                            ws, 60
                        )

                        if event.get("stream_sid") not in (
                            None, stream_sid
                        ):
                            return

                        kind = event.get("event")

                        if kind == "stop":
                            return

                        if kind != "media":
                            continue

                        if (
                            media_socket is None
                            or not media_ready.is_set()
                        ):
                            continue

                        payload = event.get(
                            "media", {}
                        ).get("payload")

                        if not isinstance(payload, str):
                            continue

                        audio = base64.b64decode(
                            payload, validate=True
                        )

                        if len(audio) % 2:
                            raise ValueError(
                                "Incomplete PCM sample"
                            )

                        pending.extend(audio)

                        while len(pending) >= 320:

                            chunk = bytes(pending[:320])
                            del pending[:320]

                            await asyncio.wait_for(
                                flow_ready.wait(), 5
                            )

                            await asyncio.wait_for(
                                media_socket.send(chunk), 5
                            )

                finally:
                    stopped.set()

            async def asterisk_to_exotel():

                pending = bytearray()

                try:
                    async for frame in media_socket:

                        if isinstance(frame, str):

                            control = json.loads(frame)
                            event = control.get("event")

                            if event == "MEDIA_XOFF":
                                flow_ready.clear()

                            elif event == "MEDIA_XON":
                                flow_ready.set()

                            continue

                        pending.extend(frame)

                        while len(pending) >= _MEDIA_CHUNK_BYTES:

                            chunk = bytes(
                                pending[:_MEDIA_CHUNK_BYTES]
                            )

                            del pending[:_MEDIA_CHUNK_BYTES]

                            await asyncio.wait_for(
                                ws.send_json({
                                    "event": "media",
                                    "stream_sid": stream_sid,
                                    "media": {
                                        "payload": base64.b64encode(
                                            chunk
                                        ).decode("ascii")
                                    }
                                }),
                                timeout=10
                            )

                finally:
                    stopped.set()

            async def wait_for_event(event, timeout):

                ready_task = asyncio.create_task(event.wait())
                stop_task = asyncio.create_task(stopped.wait())

                try:
                    await asyncio.wait(
                        [ready_task, stop_task],
                        timeout=timeout,
                        return_when=asyncio.FIRST_COMPLETED
                    )

                    return (
                        event.is_set()
                        and not stopped.is_set()
                    )

                finally:
                    ready_task.cancel()
                    stop_task.cancel()

                    await asyncio.gather(
                        ready_task,
                        stop_task,
                        return_exceptions=True
                    )

            async with websockets.connect(
                f"{ws_base}/events?app={stasis_app}",
                additional_headers=headers,
                proxy=None,
                open_timeout=10,
                close_timeout=2
            ) as events:

                try:

                    tasks.append(asyncio.create_task(
                        watch_ari(events)
                    ))

                    tasks.append(asyncio.create_task(
                        exotel_to_asterisk()
                    ))

                    await ari(
                        "POST", "channels",
                        endpoint=endpoint,
                        app=stasis_app,
                        channelId=phone_id,
                        timeout=ring_timeout
                    )

                    log.info("Ringing Beetel extension")

                    if not await wait_for_event(
                        answered, ring_timeout + 5
                    ):
                        log.info("Beetel call not answered")
                        return

                    log.info("Beetel call answered")

                    await ari(
                        "POST", "bridges",
                        type="mixing,proxy_media",
                        bridgeId=bridge_id
                    )

                    await ari(
                        "POST",
                        f"bridges/{bridge_id}/addChannel",
                        channel=phone_id
                    )

                    await ari(
                        "POST",
                        "channels/externalMedia",
                        app=stasis_app,
                        channelId=media_id,
                        external_host="INCOMING",
                        transport="websocket",
                        encapsulation="none",
                        connection_type="server",
                        format="slin",
                        direction="both",
                        transport_data="f(json)"
                    )

                    connection = await ari(
                        "GET",
                        f"channels/{media_id}/variable",
                        variable="MEDIA_WEBSOCKET_CONNECTION_ID"
                    )

                    connection_id = connection["value"]

                    media_url = (
                        ws_base.rsplit("/ari", 1)[0]
                        + "/media/" + connection_id
                    )

                    async with websockets.connect(
                        media_url,
                        subprotocols=["media"],
                        proxy=None,
                        open_timeout=10,
                        close_timeout=2
                    ) as media:

                        start = json.loads(
                            await asyncio.wait_for(
                                media.recv(), 10
                            )
                        )

                        if start.get("event") != "MEDIA_START":
                            raise ValueError(
                                "Unexpected Asterisk media event"
                            )

                        if (
                            start.get("format") != "slin"
                            or int(start.get(
                                "optimal_frame_size", 0
                            )) != 320
                        ):
                            raise ValueError(
                                "Unexpected Asterisk audio format"
                            )

                        if not await wait_for_event(
                            media_ready, 10
                        ):
                            return

                        await ari(
                            "POST",
                            f"bridges/{bridge_id}/addChannel",
                            channel=media_id
                        )

                        media_socket = media

                        tasks.append(asyncio.create_task(
                            asterisk_to_exotel()
                        ))

                        log.info(
                            "Exotel and Beetel audio bridge connected"
                        )

                        await asyncio.wait_for(
                            stopped.wait(), timeout=3600
                        )

                finally:

                    stopped.set()

                    for task in tasks:
                        task.cancel()

                    await asyncio.gather(
                        *tasks,
                        return_exceptions=True
                    )

                    for path in (
                        f"channels/{media_id}",
                        f"channels/{phone_id}",
                        f"bridges/{bridge_id}"
                    ):
                        try:
                            await client.delete(path)
                        except Exception:
                            pass

                    log.info(
                        "Exotel - Beetel audio bridge closed"
                    )

# ==========================================================
# END ASTERISK AUDIO BRIDGE
# ==========================================================


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("ivr_service:app", host="0.0.0.0", port=settings.port)
