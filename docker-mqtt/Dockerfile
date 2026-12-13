FROM python:3.11-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
RUN pip install --no-cache-dir paho-mqtt==2.1.0 kafka-python==2.2.2
COPY pipeline.py .
USER 10001:10001
ENTRYPOINT ["python", "pipeline.py"]
