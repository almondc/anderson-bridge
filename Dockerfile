FROM python:3.12-slim

# Set working directory
WORKDIR /app

# Install system CA certs and Python dependencies
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY src/ ./src/

# Create data directory for state persistence
RUN mkdir -p /data && chmod 777 /data

# Run as non-root user for security
RUN useradd -m -u 1000 appuser && \
    chown -R appuser:appuser /app /data
USER appuser

# Set Python to run unbuffered (better for Docker logs)
ENV PYTHONUNBUFFERED=1

# Run the application
CMD ["python", "-u", "src/app.py"]
