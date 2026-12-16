import socket

targets = [
    ("medical-minio", 9000),
    ("medical-kafka", 9092),
]

for host, port in targets:
    try:
        with socket.create_connection((host, port), timeout=5):
            print(f"{host}:{port} CONNECTED")
    except Exception as e:
        print(f"{host}:{port} FAILED: {e}")
