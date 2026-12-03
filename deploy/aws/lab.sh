#!/usr/bin/env bash
# Laboratorio de la Fase 4 en AWS: crear, encender, apagar, desplegar y borrar. Ver README.md.
set -euo pipefail

export AWS_PROFILE=${AWS_PROFILE:-telemetria} AWS_REGION=${AWS_REGION:-us-east-2} AWS_PAGER=""
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
repo=$(cd "$here/../.." && pwd)
stack=telemetria-lab
key=$HOME/.ssh/telemetria-lab
server_ip=10.20.0.10

usage() {
  cat >&2 <<'TXT'
usage: lab.sh <command>
  create [mini|full]               create the machines (default: full)
  status                           list machines and remaining credits
  start | stop                     power all machines on or off
  extend <hours>                   postpone the automatic stop, counting from now
  ssh <name> [command...]          open a shell (servidor, nodo-1 ... nodo-5)
  tunnel                           dashboard on http://localhost:3000, InfluxDB on 8086
  deploy-server <git-ref>          build and start InfluxDB, the server and the dashboard
  deploy-node <name> <agent> [ports]  install the agent binary; ports: service ports, e.g. 8080,50052
  delete                           delete everything, including the measured data
TXT
  exit 2
}

die() { echo "error: $*" >&2; exit 1; }

confirm() {
  [[ ${LAB_YES:-} == 1 ]] && return
  local answer
  read -r -p "$1 [y/N] " answer
  [[ $answer == y ]] || die "cancelled"
}

# Filas "nombre id estado tipo ip" de las máquinas del laboratorio.
# shellcheck disable=SC2016 # las comillas invertidas son de JMESPath, no de la shell
machines() {
  aws ec2 describe-instances \
    --filters "Name=tag:aws:cloudformation:stack-name,Values=$stack" \
              "Name=instance-state-name,Values=pending,running,stopping,stopped" \
    --query 'Reservations[].Instances[].[Tags[?Key==`Name`]|[0].Value,InstanceId,State.Name,InstanceType,PrivateIpAddress]' \
    --output text | sort
}

ids() { machines | awk '{ print $2 }'; }

id_of() {
  local id
  id=$(machines | awk -v name="$1" '$1 == name { print $2 }')
  [[ -n $id ]] || die "machine $1 does not exist"
  echo "$id"
}

# SSH a través del punto de acceso de AWS: las máquinas no tienen ningún puerto abierto a internet.
remote() {
  local name=$1 id
  shift
  id=$(id_of "$name")
  ssh -i "$key" -o IdentitiesOnly=yes -o ServerAliveInterval=30 -o LogLevel=ERROR \
    -o UserKnownHostsFile="$key.known_hosts" -o StrictHostKeyChecking=accept-new \
    -o ProxyCommand="aws ec2-instance-connect open-tunnel --instance-id %h" \
    "ubuntu@$id" "$@"
}

wait_ready() {
  local name tries
  for name in $(machines | awk '{ print $1 }'); do
    for tries in $(seq 1 30); do
      # cloud-init devuelve 2 si terminó con avisos: la máquina está lista igualmente.
      if remote "$name" 'cloud-init status --wait >/dev/null; [ $? -ne 1 ]' </dev/null 2>/dev/null; then
        echo "$name ready"
        continue 2
      fi
      sleep 5
    done
    die "$name did not become ready after $tries attempts"
  done
}

create() {
  local size=${1:-full} ami cost
  case $size in
    full) cost="0.27 USD/hour running, 8.80 USD/month for disks" ;;
    mini) cost="0.12 USD/hour running, 3.70 USD/month for disks" ;;
    *) usage ;;
  esac
  aws cloudformation describe-stacks --stack-name "$stack" >/dev/null 2>&1 && die "the lab already exists"
  confirm "Create the $size lab? About $cost."
  [[ -f $key ]] || ssh-keygen -q -t ed25519 -N '' -C telemetria-lab -f "$key"
  ami=$(aws ssm get-parameter --query Parameter.Value --output text \
    --name /aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id)
  echo "creating the $size lab with image $ami"
  aws cloudformation create-stack --stack-name "$stack" --template-body "file://$here/lab.yml" \
    --on-failure DELETE --tags Key=project,Value=telemetria-lab \
    --parameters "ParameterKey=PublicKey,ParameterValue=$(cat "$key.pub")" \
      "ParameterKey=AmiId,ParameterValue=$ami" "ParameterKey=Size,ParameterValue=$size" >/dev/null
  aws cloudformation wait stack-create-complete --stack-name "$stack"
  wait_ready
}

status() {
  machines | column -t
  aws freetier get-account-plan-state --region us-east-1 \
    --query '[accountPlanRemainingCredits.amount,accountPlanExpirationDate]' --output text |
    awk '{ printf "remaining credits: %s USD, plan ends %s\n", $1, substr($2, 1, 10) }'
}

start() {
  # shellcheck disable=SC2046
  aws ec2 start-instances --instance-ids $(ids) >/dev/null
  # shellcheck disable=SC2046
  aws ec2 wait instance-running --instance-ids $(ids)
  wait_ready
}

stop() {
  # shellcheck disable=SC2046
  aws ec2 stop-instances --instance-ids $(ids) >/dev/null
  # shellcheck disable=SC2046
  aws ec2 wait instance-stopped --instance-ids $(ids)
  status
}

extend() {
  [[ ${1:-} =~ ^[1-9][0-9]?$ ]] || usage
  local name
  for name in $(machines | awk '$3 == "running" { print $1 }'); do
    remote "$name" "sudo shutdown -c 2>/dev/null; sudo shutdown -h +$(($1 * 60)) 2>/dev/null" </dev/null
    echo "$name stops in $1 h"
  done
}

deploy_server() {
  local ref=${1:-}
  [[ -n $ref ]] || usage
  git -C "$repo" rev-parse --verify --quiet "$ref^{commit}" >/dev/null || die "unknown git ref $ref"
  # Solo lo que está en git: ni .env ni archivos locales.
  git -C "$repo" archive --format=tar.gz "$ref" |
    remote servidor 'rm -rf app.new && mkdir app.new && tar xzf - -C app.new'
  remote servidor "echo $(git -C "$repo" rev-parse "$ref") > app.new/DEPLOYED_COMMIT"
  remote servidor 'bash -s' <<'REMOTE'
set -euo pipefail
if ! command -v docker >/dev/null; then
  sudo apt-get update -qq
  sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq docker.io docker-buildx docker-compose-v2 >/dev/null
fi
# Los secretos se generan aquí la primera vez y no salen del servidor.
if [ ! -f lab.env ]; then
  umask 077
  sed -e "s|^INFLUXDB_ADMIN_PASSWORD=.*|INFLUXDB_ADMIN_PASSWORD=$(openssl rand -hex 24)|" \
      -e "s|^INFLUXDB_ADMIN_TOKEN=.*|INFLUXDB_ADMIN_TOKEN=$(openssl rand -hex 32)|" \
      app.new/.env.example > lab.env
fi
rm -rf app && mv app.new app
cd app
# De uno en uno: compilar todo a la vez agota la memoria.
for service in ingesta-grpc api-consulta dashboard; do
  echo "building $service"
  sudo docker compose --env-file ../lab.env -f deploy/docker-compose.yml build --quiet "$service"
done
# Sin los agentes simulados: los datos vienen de los nodos.
sudo docker compose --env-file ../lab.env -f deploy/docker-compose.yml up -d influxdb ingesta-grpc api-consulta dashboard
sudo docker compose --env-file ../lab.env -f deploy/docker-compose.yml ps --format '{{.Service}} {{.Status}}'
REMOTE
}

deploy_node() {
  local name=${1:-} binary=${2:-} ports=${3:-}
  [[ $name =~ ^nodo-[1-5]$ && -f $binary ]] || usage
  [[ -z $ports || $ports =~ ^[0-9]+(,[0-9]+)*$ ]] || usage
  remote "$name" 'cat > agent.new' < "$binary"
  remote "$name" 'bash -s' "$name" "$server_ip" "'$ports'" <<'REMOTE'
set -euo pipefail
name=$1 server_ip=$2 ports=$3
iface=$(ip -o route get "$server_ip" | sed 's/.* dev \([^ ]*\).*/\1/')
sudo install -m 755 agent.new /usr/local/bin/agente-telemetria && rm agent.new
command -v sar >/dev/null || { sudo apt-get update -qq; sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq sysstat >/dev/null; }
sudo tee /etc/agente-telemetria.toml >/dev/null <<TOML
node_id = "$name"
server_addr = "http://$server_ip:50051"
iface = "$iface"
service_ports = [$ports]
TOML
# Sin root: el único permiso extra es capturar tráfico, y solo si hay puertos que observar.
sudo tee /etc/systemd/system/agente-telemetria.service >/dev/null <<UNIT
[Unit]
Description=Telemetry agent
Wants=network-online.target
After=network-online.target
[Service]
ExecStart=/usr/local/bin/agente-telemetria /etc/agente-telemetria.toml
DynamicUser=yes
${ports:+AmbientCapabilities=CAP_NET_RAW}
CapabilityBoundingSet=${ports:+CAP_NET_RAW}
NoNewPrivileges=yes
ProtectSystem=strict
ProtectHome=yes
Restart=always
RestartSec=2
[Install]
WantedBy=multi-user.target
UNIT
sudo systemctl daemon-reload
sudo systemctl enable --quiet agente-telemetria
sudo systemctl restart agente-telemetria
sleep 3
systemctl is-active agente-telemetria
sha256sum /usr/local/bin/agente-telemetria
REMOTE
}

delete() {
  confirm "Delete every machine, disk and measurement of the lab?"
  aws cloudformation delete-stack --stack-name "$stack"
  aws cloudformation wait stack-delete-complete --stack-name "$stack"
  rm -f "$key.known_hosts"
  echo "lab deleted"
}

command=${1:-}
[[ $# -gt 0 ]] && shift
case $command in
  create) create "$@" ;;
  status) status ;;
  start) start ;;
  stop) stop ;;
  extend) extend "$@" ;;
  ssh) [[ $# -gt 0 ]] || usage; remote "$@" ;;
  tunnel) remote servidor -N -L 3000:localhost:3000 -L 8086:localhost:8086 ;;
  deploy-server) deploy_server "$@" ;;
  deploy-node) deploy_node "$@" ;;
  delete) delete ;;
  *) usage ;;
esac
