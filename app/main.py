from fastapi import FastAPI, Query, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse, FileResponse
from fastapi.staticfiles import StaticFiles
from contextlib import contextmanager
from typing import Optional, List, Literal
from dotenv import load_dotenv
from pydantic import BaseModel, Field
import psycopg2
import psycopg2.extras
import json
import io
import os
import re

# ── Absolute paths so uvicorn works from any working directory ────────────────
BASE_DIR     = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FRONTEND_DIR = os.path.join(BASE_DIR, "frontend")
load_dotenv(os.path.join(BASE_DIR, ".env"))


def get_allowed_origins() -> List[str]:
    raw = os.getenv("CORS_ALLOW_ORIGINS", "")
    if not raw.strip():
        return []
    if raw.strip() == "*":
        return ["*"]
    return [origin.strip() for origin in raw.split(",") if origin.strip()]


def get_db_config() -> dict:
    config = {
        "host": os.getenv("DB_HOST"),
        "user": os.getenv("DB_USER"),
        "password": os.getenv("DB_PASSWORD"),
        "dbname": os.getenv("DB_NAME", "avocarbon_directory"),
        "port": int(os.getenv("DB_PORT", "5432")),
        "sslmode": os.getenv("DB_SSLMODE", "require"),
        "connect_timeout": int(os.getenv("DB_CONNECT_TIMEOUT", "10")),
    }
    missing = [name for name in ("DB_HOST", "DB_USER", "DB_PASSWORD") if not os.getenv(name)]
    if missing:
        missing_list = ", ".join(missing)
        raise RuntimeError(f"Missing required database environment variables: {missing_list}")
    return config


ALLOWED_ORIGINS = get_allowed_origins()
ALLOW_CREDENTIALS = bool(ALLOWED_ORIGINS) and ALLOWED_ORIGINS != ["*"]

app = FastAPI(title="AVOCarbon Org Chart API", version="2.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_credentials=ALLOW_CREDENTIALS,
    allow_methods=["*"],
    allow_headers=["*"],
)

@contextmanager
def get_db():
    conn = psycopg2.connect(**get_db_config())
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            yield cur
        conn.commit()
    finally:
        conn.close()

def rows_to_list(rows) -> List[dict]:
    return [dict(row) for row in rows]


class EmployeeCreate(BaseModel):
    display_name: Optional[str] = Field(None, max_length=255)
    first_name: Optional[str] = Field(None, max_length=100)
    last_name: Optional[str] = Field(None, max_length=150)
    email: str = Field(..., max_length=255)
    job_title: Optional[str] = Field(None, max_length=200)
    department: Optional[str] = Field(None, max_length=100)
    site: Optional[str] = Field(None, max_length=100)
    country: Optional[str] = Field(None, max_length=50)
    account_type: Literal["person", "functional"] = "person"
    manager_id: Optional[int] = None
    depth: Optional[int] = Field(None, ge=0, le=20)


class EmployeeUpdate(BaseModel):
    display_name: Optional[str] = Field(None, max_length=255)
    first_name: Optional[str] = Field(None, max_length=100)
    last_name: Optional[str] = Field(None, max_length=150)
    email: Optional[str] = Field(None, max_length=255)
    job_title: Optional[str] = Field(None, max_length=200)
    department: Optional[str] = Field(None, max_length=100)
    site: Optional[str] = Field(None, max_length=100)
    country: Optional[str] = Field(None, max_length=50)
    account_type: Optional[Literal["person", "functional"]] = None
    manager_id: Optional[int] = None
    depth: Optional[int] = Field(None, ge=0, le=20)


EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def model_dump(model: BaseModel, exclude_unset: bool = False) -> dict:
    if hasattr(model, "model_dump"):
        return model.model_dump(exclude_unset=exclude_unset)
    return model.dict(exclude_unset=exclude_unset)


def clean_text(value):
    if isinstance(value, str):
        value = value.strip()
        return value or None
    return value


def normalize_employee_data(data: dict) -> dict:
    cleaned = {key: clean_text(value) for key, value in data.items()}
    if cleaned.get("email"):
        cleaned["email"] = cleaned["email"].lower()
    return cleaned


def validate_email(value: Optional[str]):
    if not value or not EMAIL_RE.match(value):
        raise HTTPException(status_code=422, detail="A valid employee email is required.")


def validate_display_name(data: dict):
    if not data.get("display_name"):
        generated = " ".join(
            part for part in (data.get("first_name"), data.get("last_name")) if part
        ).strip()
        if generated:
            data["display_name"] = generated
    if not data.get("display_name"):
        raise HTTPException(status_code=422, detail="Employee display name is required.")


def fetch_employee_by_id(cur, employee_id: int) -> Optional[dict]:
    cur.execute(
        """
        SELECT e.id, e.display_name, e.first_name, e.last_name, e.email,
               e.job_title, e.department, e.site, e.country,
               e.account_type, e.manager_id, e.manager_email, e.depth,
               m.display_name AS manager_name, m.email AS manager_email_resolved,
               m.job_title AS manager_title
        FROM company_members e
        LEFT JOIN company_members m ON e.manager_id = m.id
        WHERE e.id = %s;
        """,
        (employee_id,),
    )
    row = cur.fetchone()
    return dict(row) if row else None


def fetch_manager(cur, manager_id: Optional[int]) -> Optional[dict]:
    if manager_id is None:
        return None
    cur.execute(
        """
        SELECT id, display_name, email, depth
        FROM company_members
        WHERE id = %s AND account_type = 'person';
        """,
        (manager_id,),
    )
    row = cur.fetchone()
    if not row:
        raise HTTPException(status_code=422, detail="Selected manager was not found.")
    return dict(row)


def manager_is_descendant(cur, employee_id: int, manager_id: int) -> bool:
    cur.execute(
        """
        WITH RECURSIVE reports AS (
            SELECT id FROM company_members WHERE manager_id = %s
            UNION ALL
            SELECT c.id
            FROM company_members c
            JOIN reports r ON c.manager_id = r.id
        )
        SELECT 1 FROM reports WHERE id = %s LIMIT 1;
        """,
        (employee_id, manager_id),
    )
    return cur.fetchone() is not None


def validate_manager_change(cur, employee_id: Optional[int], manager_id: Optional[int]):
    if employee_id is not None and manager_id == employee_id:
        raise HTTPException(status_code=422, detail="An employee cannot be their own manager.")
    manager = fetch_manager(cur, manager_id)
    if employee_id is not None and manager_id is not None:
        if manager_is_descendant(cur, employee_id, manager_id):
            raise HTTPException(
                status_code=422,
                detail="Manager assignment would create an invalid reporting cycle.",
            )
    return manager


def resolve_employee_depth(manager: Optional[dict], requested_depth: Optional[int]) -> int:
    if requested_depth is None:
        return int(manager["depth"]) + 1 if manager else 0
    if manager and requested_depth <= int(manager["depth"]):
        raise HTTPException(
            status_code=422,
            detail="Hierarchy level must be below the selected manager level.",
        )
    return requested_depth


def sync_descendant_depths(cur, employee_id: int):
    cur.execute(
        """
        WITH RECURSIVE tree AS (
            SELECT id, depth
            FROM company_members
            WHERE id = %s

            UNION ALL

            SELECT child.id, tree.depth + 1
            FROM company_members child
            JOIN tree ON child.manager_id = tree.id
        )
        UPDATE company_members AS member
        SET depth = tree.depth
        FROM tree
        WHERE member.id = tree.id;
        """,
        (employee_id,),
    )


def build_tree(members: List[dict]) -> dict:
    """
    Build nested tree. CEO (Olivier SPICKER, depth=0, manager_id=NULL)
    is always the single root. Multiple roots are wrapped under a virtual node.
    Members are sorted so the CEO (depth=0) is always first.
    """
    def sort_key(m):
        is_ceo = 1 if m.get("email") == "olivier.spicker@avocarbon.com" else 0
        return (m.get("depth", 0), -is_ceo, m.get("display_name", ""))

    members = sorted(members, key=sort_key)

    id_map = {m["id"]: {**m, "children": []} for m in members}
    roots = []
    for m in members:
        pid = m.get("manager_id")
        if pid is None or pid not in id_map:
            roots.append(id_map[m["id"]])
        else:
            id_map[pid]["children"].append(id_map[m["id"]])

    def sort_children(node):
        node["children"].sort(key=lambda c: c.get("display_name", ""))
        for child in node["children"]:
            sort_children(child)

    for root in roots:
        sort_children(root)

    if len(roots) == 1:
        return roots[0]

    roots.sort(key=lambda r: (r.get("depth", 0), 0 if r.get("email") == "olivier.spicker@avocarbon.com" else 1))
    return {
        "id": 0,
        "display_name": "AVOCarbon Group",
        "job_title": "Global Headquarters",
        "children": roots,
    }

@app.get("/api")
def root():
    return {"message": "AVOCarbon Org Chart API", "version": "2.0.0"}

# ── Frontend ──────────────────────────────────────────────────────────────────
app.mount("/static", StaticFiles(directory=FRONTEND_DIR), name="static")

@app.get("/", response_class=FileResponse)
def serve_frontend():
    return FileResponse(os.path.join(FRONTEND_DIR, "index.html"))

# ── Health ────────────────────────────────────────────────────────────────────
@app.get("/api/health")
def health():
    try:
        with get_db() as cur:
            cur.execute("SELECT COUNT(*) AS total FROM company_members;")
            row = cur.fetchone()
        return {"status": "ok", "total_members": row["total"]}
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"DB connection failed: {e}")

# ── Filters ───────────────────────────────────────────────────────────────────
@app.get("/api/filters")
def get_filters():
    with get_db() as cur:
        cur.execute("SELECT DISTINCT site FROM company_members WHERE site IS NOT NULL ORDER BY site;")
        sites = [r["site"] for r in cur.fetchall()]
        cur.execute("SELECT DISTINCT country FROM company_members WHERE country IS NOT NULL ORDER BY country;")
        countries = [r["country"] for r in cur.fetchall()]
        cur.execute("SELECT DISTINCT department FROM company_members WHERE department IS NOT NULL ORDER BY department;")
        departments = [r["department"] for r in cur.fetchall()]
    return {"sites": sites, "countries": countries, "departments": departments}

@app.get("/api/employees")
def get_employees(
    search: Optional[str] = Query(None),
    site: Optional[str] = Query(None),
    country: Optional[str] = Query(None),
    department: Optional[str] = Query(None),
    account_type: Optional[Literal["person", "functional"]] = Query(None),
    limit: int = Query(300, ge=1, le=1000),
):
    sql = """
        SELECT e.id, e.display_name, e.first_name, e.last_name, e.email,
               e.job_title, e.department, e.site, e.country,
               e.account_type, e.manager_id, e.depth,
               m.display_name AS manager_name, m.email AS manager_email,
               m.job_title AS manager_title
        FROM company_members e
        LEFT JOIN company_members m ON e.manager_id = m.id
        WHERE 1=1
    """
    params = []
    if site:
        sql += " AND e.site = %s"
        params.append(site)
    if country:
        sql += " AND e.country = %s"
        params.append(country)
    if department:
        sql += " AND e.department = %s"
        params.append(department)
    if account_type:
        sql += " AND e.account_type = %s"
        params.append(account_type)
    if search:
        like = f"%{search.lower()}%"
        sql += """
            AND (
                LOWER(e.display_name) LIKE %s
                OR LOWER(e.email) LIKE %s
                OR LOWER(COALESCE(e.job_title, '')) LIKE %s
                OR LOWER(COALESCE(e.department, '')) LIKE %s
            )
        """
        params.extend([like, like, like, like])
    sql += """
        ORDER BY CASE WHEN e.email='olivier.spicker@avocarbon.com' THEN 0 ELSE 1 END,
                 e.depth, e.display_name
        LIMIT %s;
    """
    params.append(limit)
    with get_db() as cur:
        cur.execute(sql, params)
        employees = rows_to_list(cur.fetchall())
    return {"total": len(employees), "employees": employees}


@app.get("/api/managers")
def get_managers(
    search: Optional[str] = Query(None),
    exclude_id: Optional[int] = Query(None),
    limit: int = Query(500, ge=1, le=1000),
):
    sql = """
        SELECT id, display_name, email, job_title, department, site, country, depth
        FROM company_members
        WHERE account_type = 'person'
    """
    params = []
    if exclude_id is not None:
        sql += " AND id <> %s"
        params.append(exclude_id)
    if search:
        like = f"%{search.lower()}%"
        sql += " AND (LOWER(display_name) LIKE %s OR LOWER(email) LIKE %s OR LOWER(COALESCE(job_title, '')) LIKE %s)"
        params.extend([like, like, like])
    sql += " ORDER BY depth, display_name LIMIT %s;"
    params.append(limit)
    with get_db() as cur:
        cur.execute(sql, params)
        managers = rows_to_list(cur.fetchall())
    return {"total": len(managers), "managers": managers}


@app.post("/api/employees", status_code=201)
def create_employee(payload: EmployeeCreate):
    data = normalize_employee_data(model_dump(payload))
    validate_email(data.get("email"))
    validate_display_name(data)

    with get_db() as cur:
        manager = validate_manager_change(cur, None, data.get("manager_id"))
        data["depth"] = resolve_employee_depth(manager, data.get("depth"))
        data["manager_email"] = manager["email"] if manager else None

        try:
            cur.execute(
                """
                INSERT INTO company_members (
                    display_name, first_name, last_name, email,
                    job_title, department, site, country,
                    account_type, manager_id, manager_email, depth
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING id;
                """,
                (
                    data.get("display_name"),
                    data.get("first_name"),
                    data.get("last_name"),
                    data.get("email"),
                    data.get("job_title"),
                    data.get("department"),
                    data.get("site"),
                    data.get("country"),
                    data.get("account_type", "person"),
                    data.get("manager_id"),
                    data.get("manager_email"),
                    data.get("depth"),
                ),
            )
        except psycopg2.IntegrityError as exc:
            if "company_members_email_key" in str(exc):
                raise HTTPException(status_code=409, detail="An employee with this email already exists.")
            raise

        employee_id = cur.fetchone()["id"]
        employee = fetch_employee_by_id(cur, employee_id)
    return {"message": "Employee created successfully.", "employee": employee}


@app.patch("/api/employees/{employee_id}")
@app.put("/api/employees/{employee_id}")
def update_employee(employee_id: int, payload: EmployeeUpdate):
    updates = normalize_employee_data(model_dump(payload, exclude_unset=True))
    if not updates:
        raise HTTPException(status_code=422, detail="No employee fields were provided.")
    if "email" in updates:
        validate_email(updates.get("email"))
    if "display_name" in updates and not updates.get("display_name"):
        raise HTTPException(status_code=422, detail="Employee display name is required.")

    with get_db() as cur:
        existing = fetch_employee_by_id(cur, employee_id)
        if not existing:
            raise HTTPException(status_code=404, detail="Employee not found.")

        manager_id = updates.get("manager_id", existing.get("manager_id"))
        manager = validate_manager_change(cur, employee_id, manager_id)
        if "manager_id" in updates:
            updates["manager_email"] = manager["email"] if manager else None

        if "depth" in updates or "manager_id" in updates:
            updates["depth"] = resolve_employee_depth(manager, updates.get("depth"))

        allowed = [
            "display_name",
            "first_name",
            "last_name",
            "email",
            "job_title",
            "department",
            "site",
            "country",
            "account_type",
            "manager_id",
            "manager_email",
            "depth",
        ]
        assignments = []
        params = []
        for key in allowed:
            if key in updates:
                assignments.append(f"{key} = %s")
                params.append(updates[key])
        params.append(employee_id)

        try:
            cur.execute(
                f"""
                UPDATE company_members
                SET {", ".join(assignments)}
                WHERE id = %s
                RETURNING id;
                """,
                params,
            )
        except psycopg2.IntegrityError as exc:
            if "company_members_email_key" in str(exc):
                raise HTTPException(status_code=409, detail="An employee with this email already exists.")
            raise

        sync_descendant_depths(cur, employee_id)
        employee = fetch_employee_by_id(cur, employee_id)
    return {"message": "Employee updated successfully.", "employee": employee}

# ── Members ───────────────────────────────────────────────────────────────────
@app.get("/api/members")
def get_members(
    site: Optional[str] = Query(None),
    country: Optional[str] = Query(None),
    department: Optional[str] = Query(None),
    depth: Optional[int] = Query(None),
    account_type: Optional[str] = Query(None),
    search: Optional[str] = Query(None),
):
    sql = """
        SELECT id, display_name, first_name, last_name, email,
               job_title, department, site, country,
               account_type, manager_id, depth
        FROM company_members WHERE 1=1
    """
    params = []
    if site:              sql += " AND site = %s";         params.append(site)
    if country:           sql += " AND country = %s";      params.append(country)
    if department:        sql += " AND department = %s";   params.append(department)
    if depth is not None: sql += " AND depth = %s";        params.append(depth)
    if account_type:      sql += " AND account_type = %s"; params.append(account_type)
    if search:
        sql += " AND (LOWER(display_name) LIKE %s OR LOWER(job_title) LIKE %s)"
        like = f"%{search.lower()}%"
        params.extend([like, like])
    sql += " ORDER BY CASE WHEN email='olivier.spicker@avocarbon.com' THEN 0 ELSE 1 END, depth, display_name;"
    with get_db() as cur:
        cur.execute(sql, params)
        members = rows_to_list(cur.fetchall())
    return {"total": len(members), "members": members}

# ── Org Tree ──────────────────────────────────────────────────────────────────
@app.get("/api/org-tree")
def get_org_tree(
    site: Optional[str] = Query(None),
    country: Optional[str] = Query(None),
    department: Optional[str] = Query(None),
    max_depth: Optional[int] = Query(None),
):
    sql = """
        SELECT id, display_name, email, job_title, department,
               site, country, depth, manager_id
        FROM vw_org_chart
        WHERE 1=1
    """
    params = []
    if max_depth is not None:
        sql += " AND depth <= %s"; params.append(max_depth)
    sql += " ORDER BY CASE WHEN email='olivier.spicker@avocarbon.com' THEN 0 ELSE 1 END, depth, display_name;"

    with get_db() as cur:
        cur.execute(sql, params)
        all_people = rows_to_list(cur.fetchall())

    if site or country or department:
        id_lookup = {m["id"]: m for m in all_people}

        def get_ancestors(mid):
            ids = set()
            cur_m = id_lookup.get(mid)
            while cur_m and cur_m.get("manager_id"):
                ids.add(cur_m["manager_id"])
                cur_m = id_lookup.get(cur_m["manager_id"])
            return ids

        matched_ids = set()
        for m in all_people:
            if site       and m.get("site")       != site:       continue
            if country    and m.get("country")    != country:    continue
            if department and m.get("department") != department: continue
            matched_ids.add(m["id"])

        ancestor_ids = set()
        for mid in list(matched_ids):
            ancestor_ids |= get_ancestors(mid)

        keep = matched_ids | ancestor_ids
        all_people = [m for m in all_people if m["id"] in keep]

    return build_tree(all_people)

# ── Stats ─────────────────────────────────────────────────────────────────────
@app.get("/api/stats")
def get_stats():
    with get_db() as cur:
        cur.execute("""
            SELECT
                COUNT(*) FILTER (WHERE account_type='person')     AS total_people,
                COUNT(*) FILTER (WHERE account_type='functional') AS total_functional,
                COUNT(DISTINCT site)       AS total_sites,
                COUNT(DISTINCT country)    AS total_countries,
                COUNT(DISTINCT department) AS total_departments
            FROM company_members;
        """)
        totals = dict(cur.fetchone())
        cur.execute("""
            SELECT country, COUNT(*) AS cnt FROM company_members
            WHERE account_type='person' AND country IS NOT NULL
            GROUP BY country ORDER BY cnt DESC;
        """)
        by_country = {r["country"]: r["cnt"] for r in cur.fetchall()}
        cur.execute("""
            SELECT department, COUNT(*) AS cnt FROM company_members
            WHERE account_type='person' AND department IS NOT NULL
            GROUP BY department ORDER BY cnt DESC LIMIT 10;
        """)
        by_department = {r["department"]: r["cnt"] for r in cur.fetchall()}
        cur.execute("""
            SELECT depth, COUNT(*) AS cnt FROM company_members
            WHERE account_type='person' GROUP BY depth ORDER BY depth;
        """)
        by_depth = {r["depth"]: r["cnt"] for r in cur.fetchall()}
        cur.execute("SELECT * FROM vw_site_summary ORDER BY total_members DESC;")
        site_summary = rows_to_list(cur.fetchall())
    return {**totals, "by_country": by_country, "by_department": by_department,
            "by_depth": by_depth, "site_summary": site_summary}

# ── Reporting chain ───────────────────────────────────────────────────────────
@app.get("/api/reporting-chain/{email}")
def get_reporting_chain(email: str):
    with get_db() as cur:
        cur.execute("SELECT * FROM fn_reporting_chain(%s);", (email,))
        chain = rows_to_list(cur.fetchall())
    if not chain:
        raise HTTPException(status_code=404, detail=f"No member found: {email}")
    return chain

# ── All reports ───────────────────────────────────────────────────────────────
@app.get("/api/all-reports/{email}")
def get_all_reports(email: str):
    with get_db() as cur:
        cur.execute("SELECT id FROM company_members WHERE email = %s;", (email,))
        if not cur.fetchone():
            raise HTTPException(status_code=404, detail=f"No member found: {email}")
        cur.execute("SELECT * FROM fn_all_reports(%s);", (email,))
        reports = rows_to_list(cur.fetchall())
    return {"manager_email": email, "total": len(reports), "reports": reports}

# ── Single member ─────────────────────────────────────────────────────────────
@app.get("/api/member/{email}")
def get_member(email: str):
    with get_db() as cur:
        cur.execute("""
            SELECT e.id, e.display_name, e.first_name, e.last_name, e.email,
                   e.job_title, e.department, e.site, e.country,
                   e.account_type, e.manager_id, e.depth,
                   m.display_name AS manager_name, m.email AS manager_email, m.job_title AS manager_title
            FROM company_members e
            LEFT JOIN company_members m ON e.manager_id = m.id
            WHERE e.email = %s;
        """, (email,))
        row = cur.fetchone()
    if not row:
        raise HTTPException(status_code=404, detail=f"No member found: {email}")
    return dict(row)

# ── Export JSON ───────────────────────────────────────────────────────────────
@app.get("/api/export/json")
def export_json(site: Optional[str] = Query(None), country: Optional[str] = Query(None)):
    sql = """
        SELECT id, display_name, email, job_title, department,
               site, country, depth, manager_id
        FROM vw_org_chart WHERE 1=1
    """
    params = []
    if site:    sql += " AND site = %s";    params.append(site)
    if country: sql += " AND country = %s"; params.append(country)
    sql += " ORDER BY CASE WHEN email='olivier.spicker@avocarbon.com' THEN 0 ELSE 1 END, depth, display_name;"
    with get_db() as cur:
        cur.execute(sql, params)
        members = rows_to_list(cur.fetchall())
    tree = build_tree(members)
    content = json.dumps(tree, indent=2, ensure_ascii=False, default=str)
    return StreamingResponse(
        io.BytesIO(content.encode("utf-8")),
        media_type="application/json",
        headers={"Content-Disposition": "attachment; filename=avocarbon_org.json"},
    )
