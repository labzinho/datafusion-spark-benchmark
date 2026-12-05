#!/usr/bin/env bash
# ==============================================================================
# Script de Provisionamento Automático - Laboratório DataFusion × Spark
# Autor: Prof. Barbosa (infobarbosa@gmail.com)
# Repositório: https://github.com/labzinho/datafusion-spark-benchmark
#
# Cria TRÊS instâncias EC2 (r5.large: 2 vCPU, 16 GB): uma para o Apache DataFusion, uma para o
# Apache Spark (com o Comet) e o hub (code-server + harness + Prometheus + Grafana), além de um
# bucket S3 da sessão (E8). As máquinas dos motores sobem primeiro; o hub recebe os IPs privados delas.
#
# Variáveis opcionais (para testes):
#   REPO_TARBALL          URL de um .tar.gz do repositório (padrão: branch main no GitHub)
#   IMAGE_TAG             tag da imagem (padrão: latest; o CI publica uma tag por branch)
#   IMAGE                 imagem completa (padrão: ghcr.io/labzinho/...:${IMAGE_TAG})
#   INSTANCE_PROFILE      perfil IAM das instâncias (padrão: LabInstanceProfile se existir na
#                         conta, como no AWS Academy; vazio = nenhum, e o E8 fica sem S3)
#   INSTANCE_TYPE         tipo das três instâncias (padrão: r5.large; as saídas do README são desse tipo)
#   SEM_RODADA            se definido, o hub NÃO roda a rodada de referência do E5 no boot
#   EXTRA_TAGS            tags extras, no formato da AWS CLI: {Key=Project,Value=x},...
#   AUTO_TERMINATE_MIN    se definido, cada instância se encerra sozinha após N minutos
#   KEY_NAME              key pair para acesso SSH às instâncias (padrão: nenhuma)
# ==============================================================================

set -euo pipefail
export AWS_PAGER=""

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; BLUE='\033[0;34m'; CYAN='\033[0;36m'
BOLD='\033[1m'; NC='\033[0m'

REPO_TARBALL="${REPO_TARBALL:-https://github.com/labzinho/datafusion-spark-benchmark/archive/refs/heads/main.tar.gz}"
# A imagem tem só as ferramentas (DataFusion, Spark, Comet, code-server); o código do laboratório vem
# do repositório (REPO_TARBALL) e é montado nos containers.
IMAGE_TAG="${IMAGE_TAG:-latest}"
IMAGE="${IMAGE:-ghcr.io/labzinho/datafusion-spark-benchmark-lab-docker-image:${IMAGE_TAG}}"
EXTRA_TAGS="${EXTRA_TAGS:-}"
AUTO_TERMINATE_MIN="${AUTO_TERMINATE_MIN:-}"
KEY_NAME="${KEY_NAME:-}"
SEM_RODADA="${SEM_RODADA:-}"

echo -e "${CYAN}${BOLD}"
echo "==================================================================="
echo "   LABORATÓRIO DATAFUSION × SPARK - TRÊS INSTÂNCIAS EC2            "
echo "   Provisionamento Automatizado via AWS CloudShell                 "
echo "==================================================================="
echo -e "${NC}"

# ------------------------------------------------------------------------------
# 1. Região e rede
# ------------------------------------------------------------------------------
echo -e "${BLUE}[1/7] Identificando região e infraestrutura de rede...${NC}"
AWS_REGION=$(aws ec2 describe-availability-zones --query 'AvailabilityZones[0].RegionName' --output text 2>/dev/null || echo "${AWS_REGION:-${AWS_DEFAULT_REGION:-us-east-1}}")
echo -e "  -> Região detectada: ${BOLD}${AWS_REGION}${NC}"
if [ "${AWS_REGION}" != "us-east-1" ]; then
    echo -e "${YELLOW}  [AVISO] Recomenda-se a região Norte da Virgínia (us-east-1) no AWS Academy.${NC}"
fi

VPC_ID=$(aws ec2 describe-vpcs --region "${AWS_REGION}" --filters "Name=isDefault,Values=true" \
    --query "Vpcs[0].VpcId" --output text)
if [ -z "${VPC_ID}" ] || [ "${VPC_ID}" == "None" ]; then
    echo -e "${RED}[ERRO] Nenhuma VPC padrão encontrada na região ${AWS_REGION}.${NC}"; exit 1
fi
echo -e "  -> VPC Padrão: ${BOLD}${VPC_ID}${NC}"

# r5.large (2 vCPU, 16 GB, sem burst de CPU): o AWS Academy (Learner Lab) só permite instâncias
# até "large", e os motores precisam dos 16 GB (o Spark recebe 12 GB; o DataFusion usa o que precisar).
INSTANCE_TYPE="${INSTANCE_TYPE:-r5.large}"
AZS=$(aws ec2 describe-instance-type-offerings --region "${AWS_REGION}" --location-type availability-zone \
    --filters "Name=instance-type,Values=${INSTANCE_TYPE}" --query "InstanceTypeOfferings[].Location" \
    --output text | tr '\t' ',')
if [ -z "${AZS}" ]; then
    echo -e "${RED}[ERRO] Nenhuma zona da região ${AWS_REGION} oferece ${INSTANCE_TYPE}.${NC}"; exit 1
fi
# As três instâncias ficam na MESMA subnet (e na mesma zona): latência baixa e tráfego interno sem custo.
read -r SUBNET_ID SUBNET_AZ < <(aws ec2 describe-subnets --region "${AWS_REGION}" \
    --filters "Name=vpc-id,Values=${VPC_ID}" "Name=availability-zone,Values=${AZS}" \
    --query "Subnets[0].[SubnetId,AvailabilityZone]" --output text)
if [ -z "${SUBNET_ID}" ] || [ "${SUBNET_ID}" == "None" ]; then
    echo -e "${RED}[ERRO] Nenhuma Subnet da VPC ${VPC_ID} está numa zona que oferece ${INSTANCE_TYPE}.${NC}"; exit 1
fi
echo -e "  -> Subnet: ${BOLD}${SUBNET_ID}${NC} (${SUBNET_AZ})"

# ------------------------------------------------------------------------------
# 2. Security Group
# ------------------------------------------------------------------------------
echo -e "\n${BLUE}[2/7] Configurando Security Group...${NC}"
SG_NAME="lab-dfspark-sg"
SG_ID=$(aws ec2 describe-security-groups --region "${AWS_REGION}" \
    --filters "Name=group-name,Values=${SG_NAME}" "Name=vpc-id,Values=${VPC_ID}" \
    --query "SecurityGroups[0].GroupId" --output text 2>/dev/null || true)
if [ -z "${SG_ID}" ] || [ "${SG_ID}" == "None" ]; then
    SG_ID=$(aws ec2 create-security-group --region "${AWS_REGION}" --group-name "${SG_NAME}" \
        --description "Laboratorio DataFusion x Spark (IDE, Grafana, SSH e trafego interno)" \
        --vpc-id "${VPC_ID}" ${EXTRA_TAGS:+--tag-specifications "ResourceType=security-group,Tags=[${EXTRA_TAGS}]"} \
        --query "GroupId" --output text)
    echo -e "  -> Security Group criado: ${BOLD}${SG_ID}${NC}"
else
    echo -e "  -> Security Group existente: ${BOLD}${SG_ID}${NC}"
fi
for porta in 8080 3000 22; do
    aws ec2 authorize-security-group-ingress --region "${AWS_REGION}" --group-id "${SG_ID}" \
        --protocol tcp --port "${porta}" --cidr 0.0.0.0/0 >/dev/null 2>&1 || true
done
# Tráfego livre entre as três instâncias (regra autorreferenciada). As portas do agente dos motores (7000),
# do node_exporter (9100) e da Spark UI (4040) NÃO ficam abertas para a internet.
aws ec2 authorize-security-group-ingress --region "${AWS_REGION}" --group-id "${SG_ID}" \
    --protocol -1 --source-group "${SG_ID}" >/dev/null 2>&1 || true
echo -e "  -> Portas 8080 (IDE), 3000 (Grafana) e 22 abertas; tráfego livre entre as instâncias do grupo"

# ------------------------------------------------------------------------------
# 3. AMI
# ------------------------------------------------------------------------------
echo -e "\n${BLUE}[3/7] Consultando a AMI do Ubuntu Server 24.04 LTS...${NC}"
AMI_ID=$(aws ssm get-parameter --region "${AWS_REGION}" \
    --name "/aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id" \
    --query "Parameter.Value" --output text 2>/dev/null || true)
if [ -z "${AMI_ID}" ] || [ "${AMI_ID}" == "None" ]; then
    echo -e "${RED}[ERRO] Falha ao recuperar o ID da AMI via SSM Parameter Store.${NC}"; exit 1
fi
echo -e "  -> AMI: ${BOLD}${AMI_ID}${NC}"

# O LabInstanceProfile existe automaticamente no AWS Academy; em contas AWS pessoais é opcional.
# INSTANCE_PROFILE definido (mesmo vazio) tem prioridade sobre a detecção.
if [ -z "${INSTANCE_PROFILE+definido}" ]; then
    if aws iam get-instance-profile --instance-profile-name "LabInstanceProfile" >/dev/null 2>&1; then
        INSTANCE_PROFILE="LabInstanceProfile"
    else
        INSTANCE_PROFILE=""
    fi
fi
if [ -n "${INSTANCE_PROFILE}" ]; then
    echo -e "  -> IAM Instance Profile: ${BOLD}${INSTANCE_PROFILE}${NC}"
else
    echo -e "  -> Sem Instance Profile (normal fora do AWS Academy)."
fi

# ------------------------------------------------------------------------------
# 4. Bucket S3 da sessão (E8)
# ------------------------------------------------------------------------------
SUFIXO="$(TZ=America/Sao_Paulo date +%Y-%m-%d_%H_%M_%S)"
echo -e "\n${BLUE}[4/7] Criando o bucket S3 da sessão...${NC}"
CONTA=$(aws sts get-caller-identity --query Account --output text)
BUCKET="lab-dfspark-${CONTA}-$(TZ=America/Sao_Paulo date +%Y%m%d%H%M%S)"
if [ "${AWS_REGION}" == "us-east-1" ]; then
    aws s3api create-bucket --bucket "${BUCKET}" --region "${AWS_REGION}" >/dev/null
else
    aws s3api create-bucket --bucket "${BUCKET}" --region "${AWS_REGION}" \
        --create-bucket-configuration "LocationConstraint=${AWS_REGION}" >/dev/null
fi
echo -e "  -> Bucket: ${BOLD}s3://${BUCKET}${NC} (apague ao terminar: aws s3 rb s3://${BUCKET} --force)"

# ------------------------------------------------------------------------------
# Lançamento de uma instância
# ------------------------------------------------------------------------------
COMUM_UD='#!/bin/bash
export HOME=/root DEBIAN_FRONTEND=noninteractive
'"${AUTO_TERMINATE_MIN:+shutdown -h +${AUTO_TERMINATE_MIN}}"'
apt-get update -y
apt-get install -y docker.io python3 curl
systemctl enable --now docker
usermod -aG docker ubuntu
mkdir -p /opt/bench
until curl -fsSL "'"${REPO_TARBALL}"'" | tar -xz --strip-components=1 -C /opt/bench; do sleep 10; done
until docker pull "'"${IMAGE}"'"; do sleep 10; done
'

lanca() {  # papel, user-data
    local nome="lab-bench-$1-${SUFIXO}" args=()
    [ -n "${INSTANCE_PROFILE}" ] && args+=(--iam-instance-profile "Name=${INSTANCE_PROFILE}")
    [ -n "${AUTO_TERMINATE_MIN}" ] && args+=(--instance-initiated-shutdown-behavior terminate)
    [ -n "${KEY_NAME}" ] && args+=(--key-name "${KEY_NAME}")
    local tags="{Key=Name,Value=${nome}},{Key=Lab,Value=datafusion-spark-benchmark}${EXTRA_TAGS:+,${EXTRA_TAGS}}"
    # 60 GB: imagem (~3 GB) + TPC-H SF1, SF10 e as tabelas derivadas do E2 + o SF30 opcional do E6
    aws ec2 run-instances --region "${AWS_REGION}" --image-id "${AMI_ID}" --instance-type "${INSTANCE_TYPE}" \
        --subnet-id "${SUBNET_ID}" --security-group-ids "${SG_ID}" "${args[@]}" \
        --metadata-options "HttpTokens=required,HttpPutResponseHopLimit=2,HttpEndpoint=enabled" \
        --tag-specifications "ResourceType=instance,Tags=[${tags}]" "ResourceType=volume,Tags=[${tags}]" \
        --block-device-mappings '[{"DeviceName":"/dev/sda1","Ebs":{"VolumeSize":60,"VolumeType":"gp3","DeleteOnTermination":true}}]' \
        --user-data "$2" --query "Instances[0].InstanceId" --output text
}

ip_privado() {
    aws ec2 describe-instances --region "${AWS_REGION}" --instance-ids "$1" \
        --query "Reservations[0].Instances[0].PrivateIpAddress" --output text
}

# ------------------------------------------------------------------------------
# 5. Máquinas dos motores
# ------------------------------------------------------------------------------
echo -e "\n${BLUE}[5/7] Lançando as máquinas do DataFusion e do Spark...${NC}"
ANTERIORES=$(aws ec2 describe-instances --region "${AWS_REGION}" \
    --filters "Name=tag:Lab,Values=datafusion-spark-benchmark" "Name=instance-state-name,Values=pending,running,stopping,stopped" \
    --query "Reservations[].Instances[].[Tags[?Key=='Name']|[0].Value,InstanceId,State.Name]" --output text 2>/dev/null || true)
if [ -n "${ANTERIORES}" ]; then
    echo -e "${YELLOW}  [AVISO] Instâncias de execuções anteriores (não serão alteradas):${NC}"
    echo "${ANTERIORES}" | sed 's/^/       /'
    echo -e "${YELLOW}  Para continuar numa delas, siga 'Retomando o laboratório' no README. Se não for mais usá-las, encerre-as.${NC}"
fi

motor_ud() {  # motor
    echo "${COMUM_UD}
IMAGE='${IMAGE}' BUCKET='${BUCKET}' AWS_REGION='${AWS_REGION}' /opt/bench/ambiente/infra/motor-up.sh $1
"
}
DF_ID=$(lanca datafusion "$(motor_ud datafusion)")
echo -e "  -> DataFusion: ${BOLD}${DF_ID}${NC}"
SP_ID=$(lanca spark "$(motor_ud spark)")
echo -e "  -> Spark:      ${BOLD}${SP_ID}${NC}"
DF_IP=$(ip_privado "${DF_ID}")
SP_IP=$(ip_privado "${SP_ID}")
echo -e "  -> IPs privados: DataFusion ${BOLD}${DF_IP}${NC}, Spark ${BOLD}${SP_IP}${NC}"

# ------------------------------------------------------------------------------
# 6. Hub
# ------------------------------------------------------------------------------
echo -e "\n${BLUE}[6/7] Lançando o hub...${NC}"
HUB_UD="${COMUM_UD}
cd /opt/bench
mkdir -p results
# o harness (conteúdo da aula) vem do repositório e é montado no container; o usuário do
# code-server (UID 1000) precisa poder editar o código, gravar resultados e o __pycache__
chown -R 1000:1000 bench sql caderno casos results

cat > /opt/bench/hub.env <<ENV
PAPEL=hub
DATAFUSION_HOST=${DF_IP}
SPARK_HOST=${SP_IP}
BUCKET=${BUCKET}
ENV
sed -e 's/\${DATAFUSION_IP}/${DF_IP}/g' -e 's/\${SPARK_IP}/${SP_IP}/g' \
    ambiente/config/prometheus/prometheus.yml.tpl > ambiente/config/prometheus/prometheus.yml

docker network create bench || true
docker run -d --name prometheus --restart unless-stopped --network bench \
  -v /opt/bench/ambiente/config/prometheus/prometheus.yml:/etc/prometheus/prometheus.yml:ro prom/prometheus:v3.7.3
docker run -d --name grafana --restart unless-stopped --network bench -p 3000:3000 \
  -e GF_SECURITY_ADMIN_USER=admin -e GF_SECURITY_ADMIN_PASSWORD=admin \
  -e GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH=/var/lib/grafana/dashboards/recursos.json \
  -e PROMETHEUS_URL=http://prometheus:9090 \
  -v /opt/bench/ambiente/config/grafana/provisioning:/etc/grafana/provisioning:ro \
  -v /opt/bench/ambiente/config/grafana/dashboards:/var/lib/grafana/dashboards:ro grafana/grafana:13.0
docker run -d --name hub --restart unless-stopped --network bench -p 8080:8080 --env-file /opt/bench/hub.env \\
  -v /opt/bench/bench:/home/coder/bench/bench -v /opt/bench/sql:/home/coder/bench/sql \\
  -v /opt/bench/caderno:/home/coder/bench/caderno -v /opt/bench/casos:/home/coder/bench/casos \\
  -v /opt/bench/results:/home/coder/bench/results -v /opt/bench/README.md:/home/coder/bench/README.md:ro '${IMAGE}'

# preparação: dados (SF1 e SF10, gerados em cada máquina e conferidos por sha256), portão de corretude
# e a rodada de referência do E5, em segundo plano. Acompanhe em /var/log/bench-boot.log.
(
  until docker exec hub bench ping 2>/dev/null | grep -q '^spark: 4'; do sleep 10; done
  docker exec -u coder hub bench gen --sf 1
  docker exec -u coder hub bench check --sf 1
  docker exec -u coder hub bench gen --sf 10
  ${SEM_RODADA:+exit 0}
  docker exec -u coder hub bench run e05 --reps 1 --warmup 1 > /var/log/bench-e05.log 2>&1
) > /var/log/bench-boot.log 2>&1 &
"
HUB_ID=$(lanca hub "${HUB_UD}")
echo -e "  -> Hub:        ${BOLD}${HUB_ID}${NC}"

# ------------------------------------------------------------------------------
# 7. Aguarda e mostra o acesso
# ------------------------------------------------------------------------------
echo -e "\n${BLUE}[7/7] Aguardando as instâncias atingirem o estado 'running'...${NC}"
aws ec2 wait instance-running --region "${AWS_REGION}" --instance-ids "${DF_ID}" "${SP_ID}" "${HUB_ID}"
PUBLIC_IP=$(aws ec2 describe-instances --region "${AWS_REGION}" --instance-ids "${HUB_ID}" \
    --query "Reservations[0].Instances[0].PublicIpAddress" --output text)

echo -e "\n${GREEN}${BOLD}===================================================================${NC}"
echo -e "${GREEN}${BOLD}            AMBIENTE DE LABORATÓRIO EM PREPARAÇÃO                  ${NC}"
echo -e "${GREEN}${BOLD}===================================================================${NC}"
echo -e " ${BOLD}Hub:${NC}              lab-bench-hub-${SUFIXO} (${HUB_ID})"
echo -e " ${BOLD}DataFusion:${NC}       lab-bench-datafusion-${SUFIXO} (${DF_ID}, ${DF_IP})"
echo -e " ${BOLD}Spark:${NC}            lab-bench-spark-${SUFIXO} (${SP_ID}, ${SP_IP})"
echo -e " ${BOLD}Bucket S3:${NC}        s3://${BUCKET}"
echo -e " ${BOLD}IDE:${NC}              ${CYAN}${BOLD}http://${PUBLIC_IP}:8080${NC}  (sem senha)"
echo -e " ${BOLD}Grafana:${NC}          ${CYAN}${BOLD}http://${PUBLIC_IP}:3000${NC}  (admin / admin)"
echo -e "-------------------------------------------------------------------"
echo -e " ${BOLD}TEMPO DE INICIALIZAÇÃO:${NC} cada máquina instala o Docker e baixa a imagem;"
echo -e " depois o hub gera o TPC-H nas duas máquinas e confere as respostas."
echo -e " -> ${BOLD}A IDE fica disponível em 5 a 10 minutos.${NC} Aproveite para ler a Parte I."
echo -e " -> ${BOLD}A rodada de referência do E5 (SF10) fica pronta cerca de 1h30 depois do boot.${NC}"
echo -e " -> ${BOLD}Custo:${NC} cerca de US\$ 0,38/h pelas três. Pare as três ao terminar."
echo -e "${GREEN}${BOLD}===================================================================${NC}\n"
