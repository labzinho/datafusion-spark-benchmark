# Gerado pelo launch-lab.sh no boot do hub (os IPs privados das máquinas dos motores entram aqui)
global:
  scrape_interval: 2s
  evaluation_interval: 2s
scrape_configs:
  - job_name: node
    static_configs:
      - targets: ["${DATAFUSION_IP}:9100"]
        labels: { maquina: datafusion }
      - targets: ["${SPARK_IP}:9100"]
        labels: { maquina: spark }
  - job_name: motor
    metrics_path: /metrics
    static_configs:
      - targets: ["${DATAFUSION_IP}:7000"]
        labels: { maquina: datafusion }
      - targets: ["${SPARK_IP}:7000"]
        labels: { maquina: spark }
