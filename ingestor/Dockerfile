# Use a lightweight Python base
FROM python:3.9-slim

# Set work directory
WORKDIR /app

# Install dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy source code
COPY src/ .

# Command to run
CMD ["python", "-u", "main.py"] 
# (The -u flag is important! It disables output buffering so you see print statements immediately in logs)