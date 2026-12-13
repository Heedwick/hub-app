# Один образ и для приложения Home Assistant, и для обычного контейнера рядом с ним.
FROM python:3.13-alpine
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY heedwick_gateway ./heedwick_gateway
ENV PYTHONUNBUFFERED=1
CMD ["python", "-m", "heedwick_gateway"]
