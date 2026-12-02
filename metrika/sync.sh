#!/usr/bin/env bash
# Догоняет историю одного счётчика: запускает insert.py порциями (DAY_COUNT дней),
# пока конец отрезка в dates.txt раньше сегодняшнего дня. Остаток (включая сегодня)
# догрузит ночной cron, когда день будет полным.
set -euo pipefail

cd "$(dirname "$(realpath "$0")")"

PYTHON=./.venv/bin/python
TODAY=$(date +%F)

while true; do
    end=$(cut -d, -f2 dates.txt | tr -d '[:space:]')
    if [[ ! "$end" < "$TODAY" ]]; then
        echo "$(basename "$PWD"): догнали, в dates.txt $(cat dates.txt)"
        break
    fi
    echo "$(basename "$PWD"): импорт $(cat dates.txt)"
    PYTHONUNBUFFERED=1 "$PYTHON" insert.py >> logs 2>&1
    ./progress.sh | head -n 1
done
