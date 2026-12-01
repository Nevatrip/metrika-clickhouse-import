#!/usr/bin/env bash
# Прогресс загрузки истории одного счётчика: сколько дней от FIRST_DATE до сегодня
# уже загружено (всё, что раньше начала отрезка в dates.txt), и последняя строка лога.
cd "$(dirname "$(realpath "$0")")"

name=$(basename "$PWD")
first=$(sed -n "s/^FIRST_DATE=['\"]\{0,1\}\([0-9-]*\).*/\1/p" .env 2>/dev/null)
start=$(cut -d, -f1 dates.txt 2>/dev/null | tr -d '[:space:]')

if [[ -z "$first" || -z "$start" ]]; then
    echo "$name: нет .env или dates.txt"
    exit 0
fi

days() { echo $(( ( $(date -d "$2" +%s) - $(date -d "$1" +%s) ) / 86400 )); }

total=$(days "$first" "$(date +%F)")
done_days=$(days "$first" "$start")
(( done_days > total )) && done_days=$total
(( done_days < 0 )) && done_days=0
pct=$(( total > 0 ? done_days * 100 / total : 100 ))

filled=$(( pct / 5 ))
bar=$(printf '%*s' "$filled" '' | tr ' ' '#')$(printf '%*s' $(( 20 - filled )) '' | tr ' ' '.')

printf '%-12s [%s] %3d%%  %d/%d дн.  загружено до %s, следующий отрезок %s\n' \
    "$name" "$bar" "$pct" "$done_days" "$total" "$start" "$(cat dates.txt)"

if [[ -f logs ]]; then
    printf '%-12s последнее в логе: %s\n' '' "$(tail -n 1 logs | cut -c1-150)"
fi
