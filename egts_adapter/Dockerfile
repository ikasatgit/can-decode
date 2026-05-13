FROM python:3.9-slim
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY egts_adapter.py /app/egts_adapter.py
WORKDIR /app
CMD ["python", "egts_adapter.py"]