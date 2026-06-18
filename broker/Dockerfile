
FROM python:3.11-slim
 
WORKDIR /app
 
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
 
COPY broker.py .
COPY web3_client.py .
 
CMD ["python", "broker.py"]
