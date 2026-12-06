# Stage 1: build the React frontend.
FROM node:22-slim AS frontend
WORKDIR /frontend
COPY dashboard/frontend/package.json dashboard/frontend/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY dashboard/frontend/ ./
RUN npm run build

# Stage 2: FastAPI serves the API and the built frontend from one process.
FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir fastapi uvicorn pandas==2.3.3 pyarrow==25.0.1
COPY dashboard/backend/ backend/
COPY --from=frontend /frontend/dist frontend/dist

ENV FRONTEND_DIST=/app/frontend/dist \
    BIGDATA_OUTPUT=/root/bigdata-output \
    PYTHONUNBUFFERED=1
WORKDIR /app/backend
EXPOSE 8000
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
