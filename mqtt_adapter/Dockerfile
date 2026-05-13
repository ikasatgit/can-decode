FROM python:3.9-slim
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY mqtt_adapter.py /app/mqtt_adapter.py
WORKDIR /app
CMD ["python", "mqtt_adapter.py"]