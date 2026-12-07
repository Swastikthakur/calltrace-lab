FROM python:3.12-slim
WORKDIR /app
COPY calltrace.py sample.jsonl ./
USER 65534:65534
ENTRYPOINT ["python", "calltrace.py"]
CMD ["evaluate", "sample.jsonl"]
