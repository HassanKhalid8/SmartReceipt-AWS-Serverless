# SmartReceipt - Lambda: SmartReceipt-MonthlyReport
# Trigger: EventBridge schedule (1st of each month). By default it reports on
# the PREVIOUS month. For the demo, run it with a test event such as:
#     {"month": "2026-12"}
# and it reports on that month instead.

import os
from datetime import datetime, timezone
from decimal import Decimal

import boto3
from boto3.dynamodb.conditions import Attr

REGION = os.environ.get("AWS_REGION", "us-east-1")
EXPENSES_TABLE = os.environ.get("EXPENSES_TABLE", "SmartReceipt-Expenses")
BUDGETS_TABLE = os.environ.get("BUDGETS_TABLE", "SmartReceipt-Budgets")
TOPIC_ARN = os.environ.get("TOPIC_ARN", "")

dynamodb = boto3.resource("dynamodb", region_name=REGION)
sns = boto3.client("sns", region_name=REGION)
expenses_table = dynamodb.Table(EXPENSES_TABLE)
budgets_table = dynamodb.Table(BUDGETS_TABLE)


def previous_month():
    now = datetime.now(timezone.utc)
    idx = now.year * 12 + (now.month - 1) - 1
    return f"{idx // 12:04d}-{idx % 12 + 1:02d}"


def expenses_for_month(month):
    """Scan is fine at this scale; a big system would use a GSI."""
    items = []
    kwargs = {"FilterExpression": Attr("SortKey").begins_with(month)}
    while True:
        r = expenses_table.scan(**kwargs)
        items.extend(r.get("Items", []))
        if "LastEvaluatedKey" not in r:
            return items
        kwargs["ExclusiveStartKey"] = r["LastEvaluatedKey"]


def lambda_handler(event, context):
    month = (event or {}).get("month") or previous_month()

    per_user = {}
    for item in expenses_for_month(month):
        per_user.setdefault(item["UserID"], []).append(item)

    sent = 0
    for user_id, items in per_user.items():
        total = sum((i.get("Amount", Decimal("0")) for i in items), Decimal("0"))
        by_cat = {}
        for i in items:
            c = i.get("Category", "Other")
            by_cat[c] = by_cat.get(c, Decimal("0")) + i.get("Amount", Decimal("0"))
        top_cat, top_amt = max(by_cat.items(), key=lambda kv: kv[1])

        budget = budgets_table.get_item(Key={"UserID": user_id}).get("Item") or {}
        limit = budget.get("MonthlyLimit")
        email = budget.get("Email") or user_id

        lines = [
            f"SmartReceipt monthly report for {email}",
            f"Month: {month}",
            "",
            f"Receipts: {len(items)}",
            f"Total spent: {total}",
            f"Biggest category: {top_cat} ({top_amt})",
        ]
        if limit:
            pct = round(float(total) / float(limit) * 100, 1)
            lines.append(f"Budget: {limit}  ({pct}% used)")
        lines += ["", "By category:"]
        for c, a in sorted(by_cat.items(), key=lambda kv: kv[1], reverse=True):
            lines.append(f"  {c}: {a}")

        if TOPIC_ARN:
            sns.publish(TopicArn=TOPIC_ARN,
                        Subject=f"SmartReceipt report for {month}",
                        Message="\n".join(lines))
            sent += 1

    print(f"Report for {month}: {len(per_user)} user(s), {sent} email(s) published")
    return {"month": month, "users": len(per_user), "emails": sent}
