#!/bin/bash
# Creates the SSH user, hands the runtime settings to it and runs the SSH server.
# No application code is copied here: the pipeline's deploy_app task pulls it from Git.
set -euo pipefail

if ! id "$SSH_USER" >/dev/null 2>&1; then
  useradd --create-home --shell /bin/bash "$SSH_USER"
fi
echo "$SSH_USER:$SSH_PASSWORD" | chpasswd

install -d -o "$SSH_USER" /opt/dataops

# SSH sessions do not inherit the container's environment, so the job reads its settings
# from this file. Only the SSH user can read it, and the secrets stay out of the Airflow logs.
umask 077
: > /etc/dataops.env
for name in REPO_URL REPO_BRANCH S3_ENDPOINT_URL S3_ACCESS_KEY S3_SECRET_KEY S3_BUCKET S3_KEY \
            PG_HOST PG_PORT PG_DATABASE PG_USER PG_PASSWORD; do
  printf '%s=%q\n' "$name" "${!name}" >> /etc/dataops.env
done
chown "$SSH_USER" /etc/dataops.env
umask 022

ssh-keygen -A
mkdir -p /run/sshd
exec "$(command -v sshd)" -D -e -o PasswordAuthentication=yes -o PermitRootLogin=no
