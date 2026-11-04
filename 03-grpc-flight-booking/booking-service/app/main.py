from fastapi import FastAPI

from app.errors import install as install_errors
from app.logging import RequestLogMiddleware

app = FastAPI(title="Booking Service", version="1.0.0")
install_errors(app)
app.add_middleware(RequestLogMiddleware)


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


from app.routes import router  # noqa: E402

app.include_router(router)
