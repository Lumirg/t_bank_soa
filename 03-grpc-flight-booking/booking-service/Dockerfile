FROM python:3.12-slim AS generate

RUN pip install --no-cache-dir grpcio-tools==1.70.0 protobuf==5.29.3
WORKDIR /work
COPY proto /work/proto
RUN mkdir -p /work/generated \
    && python -m grpc_tools.protoc \
         -I/work/proto \
         --python_out=/work/generated \
         --grpc_python_out=/work/generated \
         /work/proto/flight/v1/flight.proto \
    && touch /work/generated/flight/__init__.py /work/generated/flight/v1/__init__.py

FROM python:3.12-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY booking-service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY --from=generate /work/generated /app/generated
COPY booking-service/app /app/app

ENV PYTHONPATH=/app:/app/generated
EXPOSE 8081
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8081"]
