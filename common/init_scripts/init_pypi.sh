#!/usr/bin/env bash
# ==============================================================================
# Cluster Init Script: init_pypi.sh
# Deployed to Unity Catalog Volume: /Volumes/workspace/default/common/init_scripts/init_pypi.sh
# Wheels Directory in Volume     : /Volumes/workspace/default/common/pypi
#
# In job.yml, you ONLY declare:
#   1. This init script (`/Volumes/workspace/default/common/init_scripts/init_pypi.sh`)
#   2. The PyPI packages you want under `spark_env_vars.PYPI`:
#        PYPI: |
#          pydantic==2.8.2,
#          httpx,
#          rich>=13.7.0
# ==============================================================================
set -euo pipefail

LOG_FILE="/tmp/init_pypi.log"
exec > >(tee -a "${LOG_FILE}") 2>&1

# Canonical Unity Catalog Volume location where local wheels are uploaded
WHEELS_VOLUME_DIR="/Volumes/workspace/default/common/pypi"
PYPI_INDEX_URL="https://pypi.org/simple"
PIP_BIN="/databricks/python/bin/pip"

if [ ! -x "${PIP_BIN}" ]; then
  PIP_BIN="$(command -v pip3 || command -v pip)"
fi

echo "[$(date -u +"%Y-%m-%dT%H:%M:%SZ")] Starting init_pypi.sh..."
echo "Wheels Volume Directory : ${WHEELS_VOLUME_DIR}"
echo "Fallback PyPI Index URL : ${PYPI_INDEX_URL}"

# 1. Configure global /etc/pip.conf so any pip install checks the Volume wheels first
cat << EOF > /etc/pip.conf
[global]
find-links = ${WHEELS_VOLUME_DIR}
index-url = ${PYPI_INDEX_URL}
prefer-binary = true
EOF

# 2. Install packages declared in job.yml under PYPI (with or without version constraints)
RAW_PYPI="${PYPI:-${DAB_PYPI_PACKAGES:-}}"
if [ -n "${RAW_PYPI}" ]; then
  # Normalize newlines/commas and trim any whitespace around version operators (e.g. "pydantic ==2.8.2" -> "pydantic==2.8.2")
  NORMALIZED_PKGS="$(echo "${RAW_PYPI}" \
    | sed -E 's/[[:space:]]*(==|>=|<=|~=|!=|>|<)[[:space:]]*/\1/g' \
    | tr ',\n' '  ')"

  for PKG_SPEC in ${NORMALIZED_PKGS}; do
    [ -z "${PKG_SPEC}" ] && continue
    echo "----------------------------------------------------------------------"
    echo "Resolving package: ${PKG_SPEC}"

    if [ -d "${WHEELS_VOLUME_DIR}" ] && "${PIP_BIN}" install --no-index --find-links="${WHEELS_VOLUME_DIR}" "${PKG_SPEC}"; then
      echo "✅ Installed '${PKG_SPEC}' from Databricks Volume wheel (${WHEELS_VOLUME_DIR})."
    else
      echo "⚠️  Wheel for '${PKG_SPEC}' not found in ${WHEELS_VOLUME_DIR}. Falling back to public PyPI..."
      "${PIP_BIN}" install --index-url "${PYPI_INDEX_URL}" --find-links="${WHEELS_VOLUME_DIR}" "${PKG_SPEC}"
      echo "✅ Installed '${PKG_SPEC}' from public PyPI fallback."
    fi
  done
fi

echo "[$(date -u +"%Y-%m-%dT%H:%M:%SZ")] init_pypi.sh completed."
