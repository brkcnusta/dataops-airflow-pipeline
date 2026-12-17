# Runs on spark_client (SSHOperator template). Checks out the exact commit this DAG run is pinned to.
set -euo pipefail
set -a; . /etc/dataops.env; set +a
COMMIT="{{ ti.bundle_instance.version }}"
REPO=/opt/dataops/repo
VENV=/opt/dataops/venv

[ -d "$REPO/.git" ] || git clone --quiet --branch "$REPO_BRANCH" "$REPO_URL" "$REPO"
cd "$REPO"
git remote set-url origin "$REPO_URL"
git fetch --quiet --prune origin
git merge-base --is-ancestor "$COMMIT" "origin/$REPO_BRANCH" || { echo "$COMMIT is not on $REPO_BRANCH"; exit 1; }
git checkout --quiet --force --detach "$COMMIT"
git clean -fdq

[ -x "$VENV/bin/python" ] || python3 -m venv --system-site-packages "$VENV"
"$VENV/bin/pip" install --quiet --disable-pip-version-check -r app/requirements.txt
echo "deployed: $(git log -1 --format='%h %cI %s')"
