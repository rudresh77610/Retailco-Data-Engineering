# The mock API (FastAPI).
# Start it:   python3 mock_api/app.py      (it runs at http://localhost:8000)
#
# Endpoints:
#   POST /token            OAuth2 client credentials (the token lives 15 minutes)
#   GET  /orders           ?updated_after=...&page=1&page_size=500
#   GET  /customers        ?updated_after=...&page=1&page_size=500
#   POST /admin/simulate   adds new orders and changes some old ones
#   POST /admin/add_channel   from now on the orders carry a new field: channel

import os
from urllib.parse import parse_qs

import uvicorn
from dotenv import load_dotenv
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from logic import MockState

load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".env"))

state = MockState(
    fail_rate=float(os.getenv("FAIL_RATE", "0.1")),     # 0.1 = about 1 request in 10 fails
    client_id=os.getenv("CLIENT_ID", "demo-client"),
    client_secret=os.getenv("CLIENT_SECRET", "demo-secret"),
)
app = FastAPI(title="RetailCo mock API")


def reply(result):
    status, body, headers = result
    return JSONResponse(status_code=status, content=body, headers=headers)


@app.post("/token")
async def token(request: Request):
    # the body is form data: grant_type, client_id, client_secret
    form = parse_qs((await request.body()).decode())
    grant_type = form.get("grant_type", [""])[0]
    client_id = form.get("client_id", [""])[0]
    client_secret = form.get("client_secret", [""])[0]
    return reply(state.issue_token(grant_type, client_id, client_secret))


@app.get("/orders")
def orders(request: Request, updated_after: str = "", page: int = 1, page_size: int = 500):
    return reply(state.get_records("orders", request.headers.get("authorization", ""),
                                   updated_after, page, page_size))


@app.get("/customers")
def customers(request: Request, updated_after: str = "", page: int = 1, page_size: int = 500):
    return reply(state.get_records("customers", request.headers.get("authorization", ""),
                                   updated_after, page, page_size))


@app.post("/admin/simulate")
def simulate():
    return state.simulate()


@app.post("/admin/add_channel")
def add_channel():
    return state.add_channel()


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=8000)
