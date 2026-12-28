FROM python:3.11-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1

COPY master/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY master/main.py .

CMD ["python", "main.py"]