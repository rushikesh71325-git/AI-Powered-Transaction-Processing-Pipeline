import logging
from contextlib import asynccontextmanager
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware

from core.init_db import init_db
from api.routes import router as api_router

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Manages the lifecycle events of the FastAPI application.
    Executes database table creation/verification on startup.
    """
    logger.info("Starting up FastAPI application...")
    try:
        await init_db()
    except Exception as e:
        logger.error(f"Failed to bootstrap database tables during startup: {e}")
    yield
    logger.info("Shutting down FastAPI application...")

# Initialize the FastAPI App
app = FastAPI(
    title="AI-Powered Transaction Processing Pipeline",
    description=(
        "An asynchronous backend pipeline designed to ingest transaction batches (CSVs), "
        "clean columns, flag statistical & domain anomalies, classify missing categories using "
        "Gemini 1.5 Flash, and generate spending narratives."
    ),
    version="1.0.0",
    lifespan=lifespan
)

# Configure CORS Middleware for web interface accessibility
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Register custom exception handlers for clean JSON API errors
@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    """
    Intercepts standard Pydantic validation errors and reformats them as 400 Bad Request.
    """
    logger.warning(f"Validation failure on request {request.url.path}: {exc.errors()}")
    return JSONResponse(
        status_code=400,
        content={
            "error": "Bad Request",
            "message": "Schema validation failed on input payload.",
            "details": exc.errors()
        }
    )

@app.exception_handler(Exception)
async def generic_exception_handler(request: Request, exc: Exception):
    """
    Catches unhandled errors and ensures the server returns a valid JSON error payload.
    """
    logger.error(f"Unhandled server error on request {request.url.path}: {exc}", exc_info=True)
    return JSONResponse(
        status_code=500,
        content={
            "error": "Internal Server Error",
            "message": "An unexpected error occurred on the server.",
            "details": str(exc)
        }
    )

# Basic health status route
@app.get("/health", tags=["System"])
async def health_check():
    """
    Quick endpoint for container health probes and load balancer verification.
    """
    return {
        "status": "healthy",
        "service": "transaction-pipeline-api"
    }

# Register endpoint routes under the application
app.include_router(api_router)

