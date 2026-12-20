# SmartReceipt - Lambda: SmartReceipt-Api
# One function that serves every API Gateway route:
#   POST /upload-url      -> pre-signed S3 URL for a receipt upload
#   GET  /expenses        -> list expenses (?month=YYYY-MM, or latest 50)
#   PUT  /expenses/{id}   -> edit amount / vendor / category
#   GET  /summary         -> totals, per-category totals, 6-month trend, budget
#   PUT  /budget          -> set the monthly budget
#   DELETE /expenses/{id} -> delete one of your own expenses
#   DELETE /budget        -> remove (reset) your monthly budget
#
# The user's identity ALWAYS comes from the verified Cognito token
# (event.requestContext.authorizer.jwt.claims), never from the request.

import json
import os
import re
import uuid
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from urllib.parse import unquote

import boto3
from boto3.dynamodb.conditions import Key
from botocore.config import Config
from botocore.exceptions import ClientError

REGION = os.environ.get("AWS_REGION", "us-east-1")
EXPENSES_TABLE = os.environ.get("EXPENSES_TABLE", "SmartReceipt-Expenses")
BUDGETS_TABLE = os.environ.get("BUDGETS_TABLE", "SmartReceipt-Budgets")
RECEIPTS_BUCKET = os.environ.get("RECEIPTS_BUCKET", "")

CATEGORIES = ["Food", "Groceries", "Transport", "Shopping", "Bills",
              "Health", "Entertainment", "Other"]
ALLOWED_TYPES = {"image/jpeg": "jpg", "image/png": "png"}

dynamodb = boto3.resource("dynamodb", region_name=REGION)
expenses_table = dynamodb.Table(EXPENSES_TABLE)
budgets_table = dynamodb.Table(BUDGETS_TABLE)
s3 = boto3.client("s3", region_name=REGION, config=Config(signature_version="s3v4"))

MONTH_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")


# ---------------------------------------------------------------- helpers
def _json_default(o):
    if isinstance(o, Decimal):
        return float(o)
    raise TypeError(f"Cannot serialise {type(o)}")


def respond(status, payload):
    # CORS headers are added by API Gateway (CORS settings on the HTTP API).
    return {
        "statusCode": status,
        "headers": {"Content-Type": "application/json"},
        "body": json.dumps(payload, default=_json_default),
    }


def current_month():
    return datetime.now(timezone.utc).strftime("%Y-%m")


def shift_month(ym, delta):
    y, m = int(ym[:4]), int(ym[5:7])
    idx = y * 12 + (m - 1) + delta
    return f"{idx // 12:04d}-{idx % 12 + 1:02d}"


def query_all(**kwargs):
    items = []
    while True:
        r = expenses_table.query(**kwargs)
        items.extend(r.get("Items", []))
        if "LastEvaluatedKey" not in r:
            return items
        kwargs["ExclusiveStartKey"] = r["LastEvaluatedKey"]


def month_items(user_id, month):
    return query_all(
        KeyConditionExpression=Key("UserID").eq(user_id)
        & Key("SortKey").begins_with(month)
    )


def to_public(item):
    return {
        "id": item["SortKey"],
        "date": item["SortKey"][:10],
        "vendor": item.get("Vendor", "Unknown"),
        "amount": float(item.get("Amount", 0)),
        "category": item.get("Category", "Other"),
        "confidence": float(item.get("Confidence", 0)),
        "needsReview": bool(item.get("NeedsReview", False)),
        "receiptKey": item.get("ReceiptKey", ""),
    }


def parse_body(event):
    raw = event.get("body") or "{}"
    try:
        data = json.loads(raw)
        return data if isinstance(data, dict) else {}
    except json.JSONDecodeError:
        return None


def positive_decimal(value):
    try:
        d = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    if not d.is_finite() or d <= 0 or d > Decimal("100000000"):
        return None
    return d.quantize(Decimal("0.01"))


# ----------------------------------------------------------------- routes
def upload_url(user_id, body):
    content_type = body.get("contentType", "image/jpeg")
    if content_type not in ALLOWED_TYPES:
        return respond(400, {"error": "Only JPEG or PNG images are allowed."})
    key = f"receipts/{user_id}/{uuid.uuid4().hex}.{ALLOWED_TYPES[content_type]}"
    url = s3.generate_presigned_url(
        "put_object",
        Params={"Bucket": RECEIPTS_BUCKET, "Key": key, "ContentType": content_type},
        ExpiresIn=300,  # 5 minutes
    )
    return respond(200, {"uploadUrl": url, "key": key, "contentType": content_type})


def list_expenses(user_id, params):
    month = params.get("month")
    if month:
        if not MONTH_RE.match(month):
            return respond(400, {"error": "month must look like 2026-12"})
        items = month_items(user_id, month)
        items.sort(key=lambda i: i["SortKey"], reverse=True)
    else:
        r = expenses_table.query(
            KeyConditionExpression=Key("UserID").eq(user_id),
            ScanIndexForward=False,
            Limit=50,
        )
        items = r.get("Items", [])
    return respond(200, {"expenses": [to_public(i) for i in items]})


def edit_expense(user_id, expense_id, body):
    expense_id = unquote(expense_id)
    names, values, sets = {}, {":ok": False}, []

    if "amount" in body:
        amount = positive_decimal(body["amount"])
        if amount is None:
            return respond(400, {"error": "amount must be a positive number."})
        names["#a"] = "Amount"
        values[":a"] = amount
        sets.append("#a = :a")
    if "vendor" in body:
        vendor = str(body["vendor"]).strip()[:80]
        if not vendor:
            return respond(400, {"error": "vendor cannot be empty."})
        names["#v"] = "Vendor"
        values[":v"] = vendor
        sets.append("#v = :v")
    if "category" in body:
        if body["category"] not in CATEGORIES:
            return respond(400, {"error": f"category must be one of {CATEGORIES}"})
        names["#c"] = "Category"
        values[":c"] = body["category"]
        sets.append("#c = :c")
    if not sets:
        return respond(400, {"error": "Nothing to update."})

    names["#n"] = "NeedsReview"
    sets.append("#n = :ok")  # the user has reviewed it
    try:
        r = expenses_table.update_item(
            # the key contains the caller's own UserID, so nobody can edit
            # another user's expense
            Key={"UserID": user_id, "SortKey": expense_id},
            UpdateExpression="SET " + ", ".join(sets),
            ConditionExpression="attribute_exists(UserID)",
            ExpressionAttributeNames=names,
            ExpressionAttributeValues=values,
            ReturnValues="ALL_NEW",
        )
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return respond(404, {"error": "Expense not found."})
        raise
    return respond(200, {"expense": to_public(r["Attributes"])})


def delete_expense(user_id, expense_id):
    expense_id = unquote(expense_id)
    try:
        # the key contains the caller's own UserID, so nobody can delete
        # another user's expense
        expenses_table.delete_item(
            Key={"UserID": user_id, "SortKey": expense_id},
            ConditionExpression="attribute_exists(UserID)",
        )
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return respond(404, {"error": "Expense not found."})
        raise
    return respond(200, {"deleted": expense_id})


def get_budget(user_id):
    item = budgets_table.get_item(Key={"UserID": user_id}).get("Item")
    return float(item["MonthlyLimit"]) if item else 0.0


def summary(user_id, params):
    month = params.get("month") or current_month()
    if not MONTH_RE.match(month):
        return respond(400, {"error": "month must look like 2026-12"})

    items = month_items(user_id, month)
    by_category = {}
    total = Decimal("0")
    for i in items:
        amt = i.get("Amount", Decimal("0"))
        total += amt
        cat = i.get("Category", "Other")
        by_category[cat] = by_category.get(cat, Decimal("0")) + amt

    trend = []
    for back in range(5, -1, -1):
        m = shift_month(month, -back)
        if m == month:
            t = total
        else:
            t = sum((x.get("Amount", Decimal("0")) for x in month_items(user_id, m)),
                    Decimal("0"))
        trend.append({"month": m, "total": t})

    limit = get_budget(user_id)
    return respond(200, {
        "month": month,
        "total": total,
        "count": len(items),
        "needsReview": sum(1 for i in items if i.get("NeedsReview")),
        "byCategory": by_category,
        "trend": trend,
        "budget": limit,
        "budgetUsedPercent": round(float(total) / limit * 100, 1) if limit else None,
    })


def set_budget(user_id, claims, body):
    limit = positive_decimal(body.get("limit"))
    if limit is None:
        return respond(400, {"error": "limit must be a positive number."})
    budgets_table.put_item(Item={
        "UserID": user_id,
        "MonthlyLimit": limit,
        "Email": claims.get("email", ""),
    })
    return respond(200, {"budget": limit})


def reset_budget(user_id):
    budgets_table.delete_item(Key={"UserID": user_id})
    return respond(200, {"budget": None})


# ---------------------------------------------------------------- handler
def lambda_handler(event, context):
    try:
        claims = event["requestContext"]["authorizer"]["jwt"]["claims"]
        user_id = claims["sub"]
    except (KeyError, TypeError):
        return respond(401, {"error": "Not authenticated."})

    route = event.get("routeKey", "")
    params = event.get("queryStringParameters") or {}
    path_params = event.get("pathParameters") or {}

    body = {}
    if route in ("POST /upload-url", "PUT /expenses/{id}", "PUT /budget"):
        body = parse_body(event)
        if body is None:
            return respond(400, {"error": "Invalid JSON body."})

    try:
        if route == "POST /upload-url":
            return upload_url(user_id, body)
        if route == "GET /expenses":
            return list_expenses(user_id, params)
        if route == "PUT /expenses/{id}":
            return edit_expense(user_id, path_params.get("id", ""), body)
        if route == "GET /summary":
            return summary(user_id, params)
        if route == "PUT /budget":
            return set_budget(user_id, claims, body)
        if route == "DELETE /expenses/{id}":
            return delete_expense(user_id, path_params.get("id", ""))
        if route == "DELETE /budget":
            return reset_budget(user_id)
        return respond(404, {"error": f"Unknown route: {route}"})
    except Exception as e:  # logged to CloudWatch
        print(f"ERROR on {route}: {e!r}")
        return respond(500, {"error": "Server error. Check the CloudWatch logs."})
