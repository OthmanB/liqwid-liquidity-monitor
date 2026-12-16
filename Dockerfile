FROM python:3.12-slim AS build
WORKDIR /build
COPY requirements.lock pyproject.toml ./
RUN python -m venv /opt/venv \
    && /opt/venv/bin/python -m pip install --no-cache-dir -r requirements.lock
COPY src/liqwid_liquidity_monitor/*.py ./src/liqwid_liquidity_monitor/
RUN /opt/venv/bin/python -m pip install --no-cache-dir --no-deps .

FROM python:3.12-slim
ENV PATH="/opt/venv/bin:${PATH}" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY --from=build /opt/venv /opt/venv
USER 65532:65532
ENTRYPOINT ["python", "-m", "liqwid_liquidity_monitor"]
