FROM python:3.12-slim
RUN pip install --no-cache-dir ctranslate2==4.9.5 sentencepiece==0.2.3
WORKDIR /app
COPY nmt/nmt_server.py /app/nmt_server.py
ENV HOST=0.0.0.0 PORT=8765
EXPOSE 8765
CMD ["python", "/app/nmt_server.py"]
