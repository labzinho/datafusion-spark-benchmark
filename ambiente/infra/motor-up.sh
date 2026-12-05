#!/usr/bin/env bash
# Sobe a máquina de um motor: node_exporter + o container do agente (que mantém o processo do motor).
#   ambiente/infra/motor-up.sh datafusion | spark
# Variáveis: IMAGE (imagem do laboratório), BUCKET (bucket S3 da sessão), NE_IMAGE.
set -euo pipefail
MOTOR=${1:?uso: $0 datafusion|spark}
IMAGE=${IMAGE:?defina IMAGE}
NE_IMAGE=${NE_IMAGE:-prom/node-exporter:v1.10.2}
mkdir -p /dados /var/lib/bench/controle

if ! docker ps --format '{{.Names}}' | grep -qx node-exporter; then
  docker rm -f node-exporter >/dev/null 2>&1 || true
  docker run -d --name node-exporter --restart unless-stopped --net host --pid host \
    -v /:/host:ro,rslave "$NE_IMAGE" --path.rootfs=/host >/dev/null
fi

# --net host: o agente atende na porta 7000 da máquina e alcança o perfil IAM da instância (S3, E8)
# --privileged: o `bench dropcache` (X5) esvazia o cache de páginas do sistema operacional
docker rm -f motor >/dev/null 2>&1 || true
docker run -d --name motor --restart unless-stopped --net host --privileged \
  -e PAPEL=motor -e MOTOR="$MOTOR" -e BUCKET="${BUCKET:-}" -e AWS_REGION="${AWS_REGION:-us-east-1}" \
  -v /opt/bench:/opt/bench:ro -v /dados:/dados -v /var/lib/bench/controle:/controle "$IMAGE" >/dev/null
until curl -sf localhost:7000/status >/dev/null; do sleep 2; done
docker ps --format '{{.Names}}\t{{.Image}}\t{{.Status}}'
