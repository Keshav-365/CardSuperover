FROM python:3.8.18-slim

WORKDIR /app

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt


COPY . .

EXPOSE 7000

CMD ["sh", "-c", "uvicorn score.app:app --host 0.0.0.0 --port 7000 --timeout-keep-alive 1 --log-level debug --access-log > uvicorn.log 2>&1"]