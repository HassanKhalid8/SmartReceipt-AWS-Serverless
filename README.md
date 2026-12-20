# SmartReceipt: Serverless Receipt and Expense Tracker on AWS

CE308 Cloud Computing semester project.

You take a photo of a shop receipt and upload it. AWS reads the shop name, date and total, puts the expense in a category, and shows it on a dashboard with charts. If you spend more than your monthly budget, it sends you an email.

There is no server to run. The whole app is **serverless and event-driven**, built only from AWS managed services.

**Live app:** https://smartreceipt-web-maham.s3.us-east-1.amazonaws.com/index.html
**Region:** N. Virginia (`us-east-1`)

---

## Architecture

```
 Browser (index.html, hosted on S3)
   │  1. log in / sign up ─────────────► Amazon Cognito  (returns a JWT token)
   │  2. API calls with the token ─────► API Gateway (HTTP API, JWT authorizer)
   │                                          │
   │                                          ▼
   │                                  Lambda: SmartReceipt-Api ──► DynamoDB (Expenses, Budgets)
   │  3. pre-signed upload URL ◄──────────────┘
   │
   │  4. photo uploaded straight to ───► S3 receipts bucket (private)
                                              │  5. S3 event
                                              ▼
                                  Lambda: SmartReceipt-ProcessReceipt
                                     ├─ reads the receipt: Textract → Rekognition → manual entry
                                     ├─ saves the expense ──► DynamoDB
                                     └─ over budget? ──────► SNS ──► email alert

 EventBridge (1st of every month) ──► Lambda: SmartReceipt-MonthlyReport ──► SNS ──► email summary
 CloudWatch Logs record every Lambda run.  IAM roles give each Lambda only the access it needs.
```

## AWS services used

| Service | What it does in this project |
| --- | --- |
| **Amazon S3** | One public bucket hosts the website. One private bucket stores receipt photos and starts processing when a photo arrives. |
| **Amazon Cognito** | User sign-up, email verification and login. Issues the JWT token. Our code never sees a password. |
| **API Gateway (HTTP API)** | The app's 7 API routes. A JWT authorizer rejects any request without a valid token. |
| **AWS Lambda (Python 3.12)** | Three functions: the API, receipt processing and the monthly report. |
| **Amazon DynamoDB** | NoSQL database: `SmartReceipt-Expenses` (key `UserID` + `SortKey`) and `SmartReceipt-Budgets` (key `UserID`). |
| **Amazon Rekognition / Textract** | Read the text on the receipt photo. |
| **Amazon SNS** | Topic `SmartReceipt-Alerts` sends the budget alert and monthly report emails. |
| **Amazon EventBridge** | Schedule `cron(0 3 1 * ? *)` runs the monthly report. |
| **AWS IAM** | Least-privilege roles `SmartReceipt-ApiRole` and `SmartReceipt-ProcessRole`. |
| **Amazon CloudWatch** | Logs of every Lambda run, used for testing and debugging. |

## Repository contents

```
SmartReceipt-code/
├── frontend/
│   └── index.html                 The whole web app: login, dashboard, charts, upload, 3D animations
├── backend/
│   ├── lambda_api.py              Lambda SmartReceipt-Api: serves every API route
│   ├── lambda_process_receipt.py  Lambda SmartReceipt-ProcessReceipt: started by the S3 upload event
│   └── lambda_monthly_report.py   Lambda SmartReceipt-MonthlyReport: started by EventBridge every month
├── .gitignore
└── README.md
```

## API routes (all need a valid Cognito token)

| Method and path | What it does |
| --- | --- |
| `POST /upload-url` | Returns a pre-signed S3 URL to upload one receipt (valid for 5 minutes) |
| `GET /expenses` | Lists your expenses (`?month=YYYY-MM`, or the latest 50) |
| `PUT /expenses/{id}` | Edits the amount, shop or category of one of your expenses |
| `DELETE /expenses/{id}` | Deletes one of your expenses |
| `GET /summary` | Month total, totals per category, 6-month trend and budget use |
| `PUT /budget` | Sets your monthly budget |
| `DELETE /budget` | Removes your monthly budget |

## Features

- **Secure login** with Cognito. The user's identity always comes from the verified token, never from the request body, so nobody can read or change another user's data.
- **Safe upload** through a pre-signed URL into a private bucket.
- **Automatic reading** of the receipt. Each expense shows a reading-confidence score. A low-confidence reading is marked "needs review".
- **Automatic categories** (Food, Groceries, Transport, Shopping, Bills, Health, Entertainment, Other) chosen from keywords.
- **Duplicate protection:** the same receipt uploaded twice is refused. Each record gets a fingerprint and DynamoDB writes it only if it does not already exist.
- **Budget alerts:** when the month's total passes the budget, an SNS email is sent and the dashboard shows how much the budget was exceeded by.
- **Dashboard:**
  - category doughnut chart and 6-month trend chart;
  - search, filter and sort (by date, amount, shop, category, confidence);
  - inline edit and delete;
  - budget reset.
- **Interactive UI:**
  - Three.js 3D login scene and dashboard wave;
  - custom cursor and animated counters;
  - an upload progress animation.
- **Monthly report** emailed on the 1st of every month.

## How to deploy it on your own AWS account

1. **DynamoDB:** create the table `SmartReceipt-Expenses` (partition key `UserID`, sort key `SortKey`, both strings) and the table `SmartReceipt-Budgets` (partition key `UserID`).
2. **S3:**
   - Create a private receipts bucket with a CORS rule that allows `PUT` from your website.
   - Create a second bucket for the website, with public read access to `index.html`.
3. **SNS:** create the topic `SmartReceipt-Alerts` and subscribe your email.
4. **Cognito:** create a user pool, plus an app client with `USER_PASSWORD_AUTH` enabled and no client secret.
5. **IAM:** create a role for each Lambda.
   - Each role needs basic logging, plus only the DynamoDB, S3, SNS and Rekognition/Textract actions it uses.
6. **Lambda (Python 3.12):** create the three functions from the files in `backend/` and set these environment variables:
   - `SmartReceipt-Api`: `EXPENSES_TABLE`, `BUDGETS_TABLE`, `RECEIPTS_BUCKET`
   - `SmartReceipt-ProcessReceipt`: `EXPENSES_TABLE`, `BUDGETS_TABLE`, `TOPIC_ARN`
   - `SmartReceipt-MonthlyReport`: `EXPENSES_TABLE`, `BUDGETS_TABLE`, `TOPIC_ARN`
7. **S3 event:**
   - On the receipts bucket, add an event notification for object creation under `receipts/`.
   - Point it at `SmartReceipt-ProcessReceipt`.
8. **API Gateway:**
   - Create an HTTP API with a JWT authorizer using your Cognito user pool.
   - Add the 7 routes above, all pointing at `SmartReceipt-Api`.
   - Enable CORS for `GET, POST, PUT, DELETE`.
9. **EventBridge:** add a schedule rule `cron(0 3 1 * ? *)` that starts `SmartReceipt-MonthlyReport`.
10. **Website:**
    - In `frontend/index.html`, set `CLIENT_ID` and `API_URL` at the top of the main script to your own values.
    - Upload the file to the website bucket.

`CLIENT_ID` and `API_URL` are public identifiers: every visitor's browser already sees them. No passwords, access keys or secrets are stored in this repository.

## Note about Textract

Our AWS account is on the Free plan, and that plan does not allow Amazon Textract.

To handle this, `lambda_process_receipt.py` reads each receipt in layers:
1. It tries Textract first.
2. If Textract is refused, it falls back to Rekognition `DetectText` plus our own parsing.
3. If that also fails, it falls back to manual entry.

On an account where Textract is allowed, Textract is used first with no code change.

## Group members

- Member 1: _Hassan Khalid_
- Member 2: _Ajwa Asghar_
- Member 3: _Maham Imran_
