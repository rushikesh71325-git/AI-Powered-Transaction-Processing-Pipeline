# ==========================================
# Stage 1: Dependency Compiler & Builder
# ==========================================
FROM python:3.11-slim as builder

WORKDIR /install

# Install build dependencies required to compile C extensions
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    libpq-dev \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .

# Install dependencies into a separate prefix directory
RUN pip install --no-cache-dir --prefix=/install -r requirements.txt

# ==========================================
# Stage 2: Lean Runtime Image
# ==========================================
FROM python:3.11-slim

WORKDIR /app

# Install runtime database libraries and curl for health check probes
RUN apt-get update && apt-get install -y --no-install-recommends \
    libpq5 \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Copy pre-compiled dependencies from builder stage
COPY --from=builder /install /usr/local

# Copy application source code
COPY . /app

# Expose API service port
EXPOSE 8000

# Set default execution command
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
