# SmartReceipt - Lambda: SmartReceipt-ProcessReceipt
# Trigger: S3 "ObjectCreated" event on the receipts bucket (prefix receipts/)
#
# Flow: new receipt photo -> read vendor/date/total
#       -> auto-categorize -> save in DynamoDB (duplicates are rejected)
#       -> if the month's spending is over the user's budget, email an alert (SNS)
#
# How the receipt is read (three layers, best first):
#   1. Amazon Textract AnalyzeExpense  (built for receipts)
#   2. Amazon Rekognition DetectText   (plain OCR; used if Textract is blocked
#                                        on the account, e.g. free-plan limits)
#   3. Manual entry                    (receipt saved as "needs review", amount 0)

import hashlib
import os
import re
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from urllib.parse import unquote_plus

import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

REGION = os.environ.get("AWS_REGION", "us-east-1")
EXPENSES_TABLE = os.environ.get("EXPENSES_TABLE", "SmartReceipt-Expenses")
BUDGETS_TABLE = os.environ.get("BUDGETS_TABLE", "SmartReceipt-Budgets")
TOPIC_ARN = os.environ.get("TOPIC_ARN", "")
REVIEW_BELOW = 80  # Textract confidence (0-100) under which we flag "needs review"

textract = boto3.client("textract", region_name=REGION)
rekognition = boto3.client("rekognition", region_name=REGION)
dynamodb = boto3.resource("dynamodb", region_name=REGION)
sns = boto3.client("sns", region_name=REGION)
expenses_table = dynamodb.Table(EXPENSES_TABLE)
budgets_table = dynamodb.Table(BUDGETS_TABLE)

# ------------------------------------------------------- auto-categorization
CATEGORY_KEYWORDS = {
    "Food": ["kfc", "mcdonald", "burger", "pizza", "restaurant", "cafe", "coffee",
             "biryani", "bbq", "tikka", "karahi", "juice", "bakery", "hardee",
             "domino", "foodpanda", "chai", "dine", "grill", "kitchen", "sandwich",
             "shawarma", "fries", "ice cream", "starbucks"],
    "Groceries": ["mart", "grocer", "supermarket", "carrefour", "imtiaz", "naheed",
                  "fatah", "metro", "hyperstar", "vegetable", "fruit", "milk",
                  "bread", "eggs", "rice", "flour", "atta"],
    "Transport": ["uber", "careem", "indrive", "petrol", "fuel", "pso", "shell",
                  "attock", "parco", "cng", "taxi", "parking", "toll", "bykea",
                  "diesel", "motorway"],
    "Shopping": ["mall", "clothing", "shoes", "khaadi", "outfitters", "sapphire",
                 "gul ahmed", "daraz", "bata", "electronics", "garments", "fashion",
                 "boutique", "stationery", "books"],
    "Bills": ["electric", "k-electric", "lesco", "wapda", "ptcl", "internet",
              "jazz", "zong", "telenor", "ufone", "nayatel", "recharge", "utility",
              "water bill", "gas bill", "sui gas"],
    "Health": ["pharmacy", "pharma", "medical", "hospital", "clinic", "chemist",
               "medicine", "lab ", "diagnostic", "dental"],
    "Entertainment": ["cinema", "movie", "netflix", "spotify", "game", "ticket",
                      "theatre", "theater", "concert"],
}


def categorize(vendor, item_texts):
    text = (vendor + " " + " ".join(item_texts)).lower()
    best, best_score = "Other", 0
    for category, words in CATEGORY_KEYWORDS.items():
        # a keyword must START a word ("atta" must not match inside "dupatta")
        score = sum(1 for w in words if re.search(r"\b" + re.escape(w), text))
        if score > best_score:
            best, best_score = category, score
    return best


# ------------------------------------------------------------ Textract parse
def parse_expense(response):
    """Pull vendor, total, date, item names and confidences out of AnalyzeExpense."""
    fields, items = {}, []
    docs = response.get("ExpenseDocuments", [])
    if docs:
        for f in docs[0].get("SummaryFields", []):
            label = f.get("Type", {}).get("Text")
            value = f.get("ValueDetection", {})
            if label and value.get("Text") and label not in fields:
                fields[label] = (" ".join(value["Text"].split()),
                                 float(value.get("Confidence", 0)))
        for group in docs[0].get("LineItemGroups", []):
            for line in group.get("LineItems", []):
                for ef in line.get("LineItemExpenseFields", []):
                    if ef.get("Type", {}).get("Text") == "ITEM":
                        t = ef.get("ValueDetection", {}).get("Text")
                        if t:
                            items.append(" ".join(t.split()))
    return fields, items


def parse_amount(text):
    m = re.search(r"\d[\d,]*(?:\.\d+)?", text or "")
    if not m:
        return None
    try:
        value = Decimal(m.group(0).replace(",", ""))
    except Exception:
        return None
    return value.quantize(Decimal("0.01")) if value > 0 else None


DATE_FORMATS = ["%d/%m/%Y", "%d-%m-%Y", "%d.%m.%Y", "%Y-%m-%d", "%Y/%m/%d",
                "%d/%m/%y", "%d-%m-%y", "%d %b %Y", "%d-%b-%Y", "%d %B %Y",
                "%b %d, %Y", "%B %d, %Y", "%d-%b-%y", "%m/%d/%Y"]


def parse_date(text):
    if not text:
        return None
    # keep only the date part if a time follows ("14/12/2026 18:32")
    cleaned = re.split(r"\s+\d{1,2}:\d{2}", text.strip())[0].strip()
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(cleaned, fmt).date()
        except ValueError:
            continue
    return None


# ----------------------------------------------------- Rekognition parsing
AMOUNT_RE = re.compile(r"\d{1,3}(?:,\d{3})+(?:\.\d{1,2})?|\d+\.\d{1,2}|\d+")
TOTAL_KEYWORDS = ["grand total", "net total", "total amount", "total payable",
                  "amount due", "amount payable", "balance due", "net payable",
                  "total due", "bill total", "total"]
SKIP_FOR_GENERIC_TOTAL = ["subtotal", "sub total", "sub-total", "items", "item count",
                          "qty", "quantity", "tax", "gst", "vat", "discount",
                          "change", "tendered", "cash", "points", "saved"]
VENDOR_SKIP = ["receipt", "invoice", "bill", "tel", "phone", "ntn", "strn", "gst",
               "date", "cashier", "order", "table", "www", "http", "thank", "welcome"]
DATE_PATTERNS = [
    re.compile(r"\b\d{1,2}[/\-.]\d{1,2}[/\-.]\d{2,4}\b"),
    re.compile(r"\b\d{4}[/\-]\d{1,2}[/\-]\d{1,2}\b"),
    re.compile(r"\b\d{1,2}[ \-](?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*[ \-,]*\d{2,4}\b", re.I),
]


def amounts_in(text):
    out = []
    for m in AMOUNT_RE.findall(text or ""):
        try:
            v = Decimal(m.replace(",", ""))
        except Exception:
            continue
        if v > 0:
            out.append(v.quantize(Decimal("0.01")))
    return out


def rek_lines(response):
    """LINE detections as dicts, in top-to-bottom reading order."""
    lines = []
    for d in response.get("TextDetections", []):
        if d.get("Type") != "LINE" or not d.get("DetectedText"):
            continue
        box = d.get("Geometry", {}).get("BoundingBox", {})
        top, height = float(box.get("Top", 0)), float(box.get("Height", 0))
        lines.append({"text": " ".join(d["DetectedText"].split()),
                      "conf": float(d.get("Confidence", 0)),
                      "left": float(box.get("Left", 0)),
                      "top": top, "mid": top + height / 2})
    lines.sort(key=lambda l: (l["top"], l["left"]))
    return lines


def rek_vendor(lines):
    for l in lines[:8]:  # the shop name is at the top
        letters = sum(c.isalpha() for c in l["text"])
        if letters < 3 or letters / max(len(l["text"]), 1) < 0.5:
            continue
        low = l["text"].lower()
        if any(w in low for w in VENDOR_SKIP) or parse_date(l["text"]):
            continue
        return l["text"][:80], l["conf"]
    return "", 0.0


def rek_total(lines):
    """Returns (amount_text, confidence, guessed)."""
    for kw in TOTAL_KEYWORDS:
        hits = [l for l in lines if kw in l["text"].lower()]
        if kw == "total":
            hits = [l for l in hits
                    if not any(w in l["text"].lower() for w in SKIP_FOR_GENERIC_TOTAL)]
        for l in sorted(hits, key=lambda x: x["top"], reverse=True):  # lowest on the page first
            found = amounts_in(l["text"])
            if found:
                return str(found[-1]), l["conf"], False
            # the amount may be a separate line on the same row (to the right)...
            same_row = [o for o in lines if o is not l and abs(o["mid"] - l["mid"]) < 0.02
                        and o["left"] > l["left"] and amounts_in(o["text"])]
            if same_row:
                o = max(same_row, key=lambda x: x["left"])
                return str(amounts_in(o["text"])[-1]), min(l["conf"], o["conf"]), False
            # ...or on the line just below
            below = [o for o in lines if 0 < o["top"] - l["top"] < 0.05 and amounts_in(o["text"])]
            if below:
                o = min(below, key=lambda x: x["top"])
                return str(amounts_in(o["text"])[-1]), min(l["conf"], o["conf"]), False
    # no "total" line found: guess the biggest amount on the receipt
    best = None
    for l in lines:
        for a in amounts_in(l["text"]):
            if best is None or a > best[0]:
                best = (a, l["conf"])
    return (str(best[0]), best[1], True) if best else ("", 0.0, False)


def rek_date(lines):
    for l in lines:
        for pat in DATE_PATTERNS:
            m = pat.search(l["text"])
            if m and parse_date(m.group(0)):
                return m.group(0)
    return ""


def parse_rekognition(response):
    lines = rek_lines(response)
    vendor, vendor_conf = rek_vendor(lines)
    total_text, total_conf, guessed = rek_total(lines)
    return {"vendor_text": vendor, "vendor_conf": vendor_conf,
            "total_text": total_text, "total_conf": total_conf,
            "date_text": rek_date(lines), "items": [l["text"] for l in lines],
            "total_guessed": guessed}


# -------------------------------------------------------------- DynamoDB bits
def month_total(user_id, month):
    total = Decimal("0")
    kwargs = {"KeyConditionExpression": Key("UserID").eq(user_id)
              & Key("SortKey").begins_with(month)}
    while True:
        r = expenses_table.query(**kwargs)
        for i in r.get("Items", []):
            total += i.get("Amount", Decimal("0"))
        if "LastEvaluatedKey" not in r:
            return total
        kwargs["ExclusiveStartKey"] = r["LastEvaluatedKey"]


def check_budget(user_id, month, new_vendor, new_amount):
    budget = budgets_table.get_item(Key={"UserID": user_id}).get("Item")
    if not budget or not TOPIC_ARN:
        return False
    limit = budget["MonthlyLimit"]
    total = month_total(user_id, month)
    if total <= limit:
        return False
    sns.publish(
        TopicArn=TOPIC_ARN,
        Subject="SmartReceipt: budget exceeded",
        Message=(
            f"Budget alert for {budget.get('Email') or user_id}\n\n"
            f"Month: {month}\n"
            f"New expense: {new_vendor} - {new_amount}\n"
            f"Spent so far: {total}\n"
            f"Monthly budget: {limit}\n"
            f"Over budget by: {total - limit}\n"
        ),
    )
    return True


# ---------------------------------------------------------------- core logic
UNAVAILABLE = {"SubscriptionRequiredException", "OptInRequired"}
NON_RETRYABLE = {"UnsupportedDocumentException", "BadDocumentException",
                 "InvalidS3ObjectException", "DocumentTooLargeException",
                 "InvalidImageFormatException", "ImageTooLargeException"}


def read_receipt(bucket, key):
    """Try Textract, then Rekognition, then give up and ask the user to type it."""
    empty = {"reader": "manual", "vendor_text": "", "vendor_conf": 0.0, "total_text": "",
             "total_conf": 0.0, "date_text": "", "items": [], "total_guessed": False}
    try:
        response = textract.analyze_expense(
            Document={"S3Object": {"Bucket": bucket, "Name": key}})
        fields, items = parse_expense(response)
        vendor_text, vendor_conf = fields.get("VENDOR_NAME") or fields.get("NAME") or ("", 0.0)
        total_text, total_conf = (fields.get("TOTAL") or fields.get("AMOUNT_PAID")
                                  or fields.get("SUBTOTAL") or ("", 0.0))
        date_text, _ = fields.get("INVOICE_RECEIPT_DATE", ("", 0.0))
        return {"reader": "textract", "vendor_text": vendor_text, "vendor_conf": vendor_conf,
                "total_text": total_text, "total_conf": total_conf, "date_text": date_text,
                "items": items, "total_guessed": False}
    except ClientError as e:
        if e.response["Error"]["Code"] not in UNAVAILABLE:
            raise
        print("Textract is not enabled on this account - trying Rekognition")

    try:
        response = rekognition.detect_text(
            Image={"S3Object": {"Bucket": bucket, "Name": key}})
        out = parse_rekognition(response)
        out["reader"] = "rekognition"
        return out
    except ClientError as e:
        code = e.response["Error"]["Code"]
        if code in NON_RETRYABLE:
            raise
        if code in UNAVAILABLE or code in ("AccessDeniedException", "UnrecognizedClientException"):
            print(f"Rekognition unavailable ({code}) - saving as manual-entry expense")
            return empty
        raise



def process(bucket, key):
    parts = key.split("/")
    if len(parts) < 3 or parts[0] != "receipts":
        print(f"Skipping unexpected key: {key}")
        return "skipped"
    user_id = parts[1]  # set by the API Lambda from the verified Cognito token

    r = read_receipt(bucket, key)
    reader = r["reader"]
    vendor_text, vendor_conf = r["vendor_text"], r["vendor_conf"]
    total_text, total_conf = r["total_text"], r["total_conf"]
    date_text, item_texts = r["date_text"], r["items"]

    vendor = vendor_text[:80] if vendor_text else "Unknown vendor"
    amount = parse_amount(total_text)
    needs_review = r["total_guessed"]

    if amount is None:
        amount, needs_review = Decimal("0.00"), True
    if not vendor_text:
        needs_review = True
    confidence = min(vendor_conf or 0.0, total_conf or 0.0)
    if confidence < REVIEW_BELOW:
        needs_review = True

    # Use the receipt date only if it is plausible (not in the future, and no
    # older than ~2 months); otherwise use today's date and flag for review.
    today = datetime.now(timezone.utc).date()
    receipt_date = parse_date(date_text)
    if receipt_date and today - timedelta(days=62) <= receipt_date <= today:
        expense_date = receipt_date
    else:
        expense_date = today
        needs_review = True if date_text else needs_review

    category = categorize(vendor, item_texts)

    # Deterministic id: the same receipt (user + vendor + date + total) always
    # gets the same sort key, so a duplicate upload is rejected below.
    # (If nothing could be read, the file name is added to keep each
    # manual-entry receipt distinct.)
    fingerprint = hashlib.sha1(
        f"{user_id}|{vendor.lower()}|{expense_date}|{amount}|{key if reader == 'manual' else ''}".encode()
    ).hexdigest()[:12]
    sort_key = f"{expense_date.isoformat()}#{fingerprint}"

    item = {
        "UserID": user_id,
        "SortKey": sort_key,
        "Vendor": vendor,
        "Amount": amount,
        "Category": category,
        "Confidence": Decimal(str(round(confidence, 1))),
        "NeedsReview": needs_review,
        "ReceiptKey": key,
        "Reader": reader,
        "ReceiptDateRead": date_text,
        "CreatedAt": datetime.now(timezone.utc).isoformat(),
    }
    try:
        expenses_table.put_item(Item=item, ConditionExpression="attribute_not_exists(SortKey)")
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            print(f"DUPLICATE receipt ignored: {vendor} {amount} {expense_date}")
            return "duplicate"
        raise

    alerted = check_budget(user_id, expense_date.strftime("%Y-%m"), vendor, amount)
    print(f"Saved {vendor} {amount} [{category}] reader={reader} review={needs_review} alert={alerted}")
    return "saved"


def lambda_handler(event, context):
    results = []
    for record in event.get("Records", []):
        bucket = record["s3"]["bucket"]["name"]
        key = unquote_plus(record["s3"]["object"]["key"])
        try:
            results.append(process(bucket, key))
        except ClientError as e:
            code = e.response["Error"]["Code"]
            if code in NON_RETRYABLE:
                print(f"Cannot read {key}: {code} (not retrying)")
                results.append("unreadable")
            else:
                raise  # transient error: let Lambda retry and show it in CloudWatch
    return {"results": results}
