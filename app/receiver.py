from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from app.config import settings
from app.webhooks import InvalidWebhook, verify

app = FastAPI(title="webhook-receiver-demo")


@app.post("/hook")
async def hook(request: Request):
    body = await request.body()
    try:
        verify(
            settings.webhook_secret,
            request.headers.get("x-timestamp"),
            request.headers.get("x-signature"),
            body,
        )
    except InvalidWebhook as e:
        print(f"REJECTED {e.reason}", flush=True)
        return JSONResponse(status_code=401, content={"error": e.reason})
    print(f"ACCEPTED event {request.headers.get('x-event-id')}", flush=True)
    return {"ok": True}