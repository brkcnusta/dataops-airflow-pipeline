# Runs on spark_client (SSHOperator template).
set -euo pipefail
set -a; . /etc/dataops.env; set +a
cd /opt/dataops/repo
exec /opt/dataops/venv/bin/python app/clean_transactions.py --commit "{{ ti.bundle_instance.version }}"
