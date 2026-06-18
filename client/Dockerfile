FROM python:3.11-slim
WORKDIR /app
COPY client.py .
RUN pip install --no-cache-dir web3
CMD ["python", "client.py"]