FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY deployment/requirements.txt /tmp/pad-requirements.txt
RUN pip install --no-cache-dir -r /tmp/pad-requirements.txt \
    && python -c "from urllib.request import urlretrieve; urlretrieve('https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem', '/etc/rds-ca.pem')"
COPY src/ ./src/
COPY deployment/check_health.py ./check_health.py

USER 10001:10001
ENTRYPOINT ["python", "-m", "src.web_proxy"]
