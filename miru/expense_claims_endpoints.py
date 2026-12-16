"""Approval and claim export for field-worker expenses (table work_expenses).

Used by a firm's admin, not by workers. Protected by EXPENSE_ADMIN_KEY (set on Railway).
Routes:
  GET  /api/v2/expenses/pending?key=...                      expenses waiting for approval
  POST /api/v2/expenses/decide   JSON {key, id, status}       status: approved | rejected
  GET  /api/v2/expenses/claims.csv?key=...&month=YYYY-MM      approved expenses for a month, as CSV

Worker numbers are shown masked (last four digits only).
"""

import calendar
import csv
import io
import os
import re
import secrets
from datetime import date

from flask import Response, jsonify, request

STATUSES = ("approved", "rejected")
MONTH = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
CSV_COLUMNS = ["receipt_date", "worker", "merchant", "category", "description",
               "amount", "currency", "vat_amount", "status"]
SELECT = "id,from_number,amount,currency,merchant,category,description,vat_amount,receipt_date,expense_status"


def _sb():
    import library  # the existing Supabase helper, as used elsewhere in Miru
    return library._sb()


def key_ok(supplied):
    expected = os.environ.get("EXPENSE_ADMIN_KEY", "")
    return bool(expected) and secrets.compare_digest(supplied or "", expected)


def mask(number):
    digits = number or ""
    return "…" + digits[-4:] if len(digits) > 4 else "…"


def month_bounds(month):
    """(first day, first day of next month) as ISO dates, for a YYYY-MM string."""
    if not MONTH.match(month or ""):
        raise ValueError("month must be YYYY-MM")
    year, mon = int(month[:4]), int(month[5:])
    start = date(year, mon, 1)
    last = calendar.monthrange(year, mon)[1]
    end = date(year + (mon == 12), mon % 12 + 1, 1)
    return start.isoformat(), end.isoformat(), last


def to_csv(rows):
    out = io.StringIO()
    writer = csv.writer(out)
    writer.writerow(CSV_COLUMNS)
    for r in rows:
        writer.writerow([
            r.get("receipt_date") or "", mask(r.get("from_number")), r.get("merchant") or "",
            r.get("category") or "", r.get("description") or "", f"{float(r.get('amount') or 0):.2f}",
            r.get("currency") or "GBP", f"{float(r.get('vat_amount') or 0):.2f}", r.get("expense_status") or "",
        ])
    return out.getvalue()


def register_expense_claims_endpoints(app, sb_factory=_sb):

    def unauthorised():
        return jsonify({"error": "Unauthorised"}), 401

    @app.route("/api/v2/expenses/pending", methods=["GET"])
    def expenses_pending():
        if not key_ok(request.args.get("key")):
            return unauthorised()
        rows = (sb_factory().table("work_expenses").select(SELECT)
                .eq("expense_status", "pending").order("receipt_date", desc=True).limit(200).execute().data or [])
        return jsonify({"count": len(rows), "expenses": [dict(r, worker=mask(r.get("from_number")), from_number=None) for r in rows]})

    @app.route("/api/v2/expenses/decide", methods=["POST"])
    def expenses_decide():
        body = request.get_json(silent=True) or {}
        if not key_ok(body.get("key")):
            return unauthorised()
        status = body.get("status")
        if status not in STATUSES or not body.get("id"):
            return jsonify({"error": "id and status (approved or rejected) required"}), 400
        sb_factory().table("work_expenses").update({"expense_status": status}).eq("id", body["id"]).execute()
        return jsonify({"ok": True, "id": body["id"], "status": status})

    @app.route("/api/v2/expenses/claims.csv", methods=["GET"])
    def expenses_claims_csv():
        if not key_ok(request.args.get("key")):
            return unauthorised()
        try:
            start, end, _ = month_bounds(request.args.get("month", ""))
        except ValueError as e:
            return jsonify({"error": str(e)}), 400
        rows = (sb_factory().table("work_expenses").select(SELECT)
                .eq("expense_status", "approved").gte("receipt_date", start).lt("receipt_date", end)
                .order("receipt_date").execute().data or [])
        filename = f"expense-claims-{request.args.get('month')}.csv"
        return Response(to_csv(rows), mimetype="text/csv",
                        headers={"Content-Disposition": f'attachment; filename="{filename}"'})
