FROM python:3.12-slim
RUN pip install --no-cache-dir jupyterlab==4.6.5 pandas==2.3.3 clickhouse-connect==1.14.0
WORKDIR /work
CMD ["jupyter", "lab", "--ip=0.0.0.0", "--port=8888", "--no-browser", "--allow-root"]
