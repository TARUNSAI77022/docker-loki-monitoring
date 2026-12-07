FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir boto3 requests tzdata
COPY archive.py /app/
CMD ["python", "-u", "/app/archive.py"]
