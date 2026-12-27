#!/usr/bin/env bash
# ============================================================
#  农业气象大数据分析与可视化系统 · Linux / macOS 一键运行脚本
# ============================================================
set -euo pipefail
cd "$(dirname "$0")"

# ---- 按实际 JDK 路径修改 ----
export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-17-openjdk}"
export SPARK_LOCAL_IP="${SPARK_LOCAL_IP:-127.0.0.1}"
export PYTHON="${PYTHON:-python3}"

echo "============================================================"
echo "  JAVA_HOME = ${JAVA_HOME}"
echo "  PYTHON    = ${PYTHON}"
echo "============================================================"

case "${1:-all}" in
  download) "$PYTHON" scripts/01_download.py ;;
  etl)      "$PYTHON" scripts/02_etl.py ;;
  pipeline) "$PYTHON" scripts/03_run_pipeline.py --skip-etl ;;
  serve)    "$PYTHON" backend/app.py ;;
  all)
    echo "[1/4] 采集真实农业气象数据 ..."
    "$PYTHON" scripts/01_download.py
    echo; echo "[2/4] Spark ETL 清洗 ..."
    "$PYTHON" scripts/02_etl.py
    echo; echo "[3/4] 运行分析流水线 ..."
    "$PYTHON" scripts/03_run_pipeline.py --skip-etl
    echo; echo "[4/4] 启动服务 http://127.0.0.1:8000 ..."
    "$PYTHON" backend/app.py
    ;;
  *)
    cat <<'EOF'
用法: ./run_all.sh [download | etl | pipeline | serve | all]

  download   采集真实农业气象数据（NASA POWER）
  etl        运行 Spark ETL 清洗
  pipeline   运行全部分析作业 job1 - job6
  serve      启动 Web 服务
  all        依次执行 download -> etl -> pipeline -> serve
EOF
    ;;
esac
