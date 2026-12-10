#!/usr/bin/env bash
set -euo pipefail
PROJECT="$(cd "$(dirname "$0")/.." && pwd)"
VENV="$HOME/spark-venv"
DATA="$HOME/gsod-data"
java -version
python3 -m venv "$VENV"
"$VENV/bin/pip" install -q --upgrade pip
"$VENV/bin/pip" install -q "pyspark==4.1.4"
"$VENV/bin/python" -c "import pyspark; print('pyspark', pyspark.__version__)"

mkdir -p "$DATA/gsod"
cp -u "$PROJECT/data/country-list.txt" "$DATA/"
for y in "$PROJECT"/data/gsod/*; do
  echo "copy $(basename "$y") -> $DATA/gsod/"
  cp -ru "$y" "$DATA/gsod/"
done
du -sh "$DATA"
echo "SETUP_DONE"
