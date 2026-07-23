FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY processor.py windowing.py fraud.py ./

CMD ["python", "-u", "processor.py"]
