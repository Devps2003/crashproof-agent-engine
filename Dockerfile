FROM python:3.12-alpine
WORKDIR /app
COPY platform_app /app/platform_app
ENV PYTHONUNBUFFERED=1
CMD ["python", "-m", "platform_app", "serve"]
