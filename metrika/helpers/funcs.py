from collections.abc import Callable
import datetime as dt
import heapq
import inspect
import itertools
import os
import subprocess
import time
import requests as rq
import tempfile as tmp
import clickhouse_connect.driver.client as cc
from clickhouse_connect.driver.tools import insert_file
import clickhouse_driver as cd
import re

import helpers.urls as urls

def get_table_names(prefix: str, attributions: list[str]|None = None, part_number: int|None = None):
    """Получить генератор, выдающий имена таблиц clickhouse по атрибуциям"""
    if attributions is None:
        yield get_table_name(prefix, None, part_number)
    else:
        for a in attributions:
            yield get_table_name(prefix, a, part_number)

def get_table_name(prefix: str, attribution: str|None = None, number: int|None = None):
    arr = [prefix]
    if attribution is not None:
        arr.append(attribution)
    if number is not None:
        arr.append(str(number))

    return '_'.join(arr)

def create_table_queries(prefix: str, params: list[tuple[str, str, str]], tree_keys: list[str], attributions: list[str]|None = None, part_number: int|None = None):
    """Получить генератор, выдающий запросы на создание таблиц clickhouse по агрегациям"""
    attr_list = [f"`{p[2]}` {p[1]}" for p in params]

    order = 'tuple()'
    if len(tree_keys) == 1:
        order = tree_keys[0]
    elif len(tree_keys) > 1:
        order = f"({', '.join(tree_keys)})"

    for table_name in get_table_names(prefix, attributions, part_number):
        q = f"CREATE TABLE IF NOT EXISTS {table_name} ("
        q += ", ".join(attr_list)
        q += f") ENGINE = ReplacingMergeTree ORDER BY {order} SETTINGS min_bytes_for_wide_part = 10000000000, min_rows_for_wide_part = 1000000000"

        yield q

def table_fields(params: list[tuple[str, str, str]]):
    """Получить список имён полей таблицы clickhouse"""
    return [p[2] for p in params]

def metrika_fields(params: list[tuple[str, str, str]]):
    """Получить список имён полей таблицы clickhouse"""
    return [p[0] for p in params]

def divide_yandex_params(params: list[tuple[str, str, str]], limit: int = 3000, added_params: list[tuple[str, str, str]] = []):
    """Получить генератор, выдающий индексы для разделения параметров запроса к метрике с учётом дополнительных параметров, включённых во все запросы"""
    for p in added_params:
        limit -= len(p[0])

    if limit <= 0:
        return None

    char_count = 0
    first_index = 0
    last_index = 0

    for p in params:
        char_count += len(p[0]) + 1 # Ещё один для запятой

        if char_count <= limit:
            last_index += 1
        else:
            if first_index == last_index:
                raise Exception('Too long parameter')

            yield (first_index, last_index)

            first_index = last_index
            last_index += 1
            char_count = len(p[0])

    if first_index == last_index:
        raise Exception('Too long parameter')
    yield (first_index, last_index)

def get_init_dates(date: str, period_days: int):
    """Получить даты, выставляемые при инициализации"""
    DAY_SECONDS = 24 * 3600

    first_date = dt.datetime.fromisoformat(date)

    yesterday = time.time() - DAY_SECONDS

    period_delta = dt.timedelta(days=period_days)
    after_period = (first_date + period_delta).timestamp()

    last_date = dt.date.fromtimestamp(min(yesterday, after_period))

    return f"{first_date.date().isoformat()},{last_date.isoformat()}"

def get_next_dates(date: str, period_days: int):
    """Получить даты, выставляемые после вставки метрики в таблицы"""
    day_delta = dt.timedelta(days=1)

    first_date = dt.datetime.fromisoformat(date) + day_delta

    today = time.time()

    period_delta = dt.timedelta(days=period_days)
    after_period = (first_date + period_delta).timestamp()

    last_date = dt.date.fromtimestamp(min(today, after_period))

    return f"{first_date.date().isoformat()},{last_date.isoformat()}"

def metrika_request(
    method: str,
    url: str,
    request_headers: dict[str, str],
    log_func: Callable[[str], None],
    params: dict | None = None,
    max_wait: int = 4 * 3600,
) -> rq.Response:
    """Запрос к API Метрики с повтором при исчерпанной квоте (429), ошибках сервера и сети.
    Квота общая на токен (все счётчики), поэтому ждём, а не падаем.
    Возвращает ответ с кодом < 500 и != 429; остальные коды проверяет вызывающий."""
    delay = 60
    waited = 0
    while True:
        try:
            resp = rq.request(method, url, headers=request_headers, params=params, timeout=300)
            if resp.status_code != 429 and resp.status_code < 500:
                return resp
            reason = f"HTTP {resp.status_code}: {resp.text[:200]}"
        except rq.RequestException as exc:
            reason = f"{type(exc).__name__}: {exc}"

        if waited >= max_wait:
            raise Exception(f"Metrika API unavailable for {waited // 60} min, last error: {reason}")

        log_func(f"METRIKA API RETRY IN {delay}s ({reason})")
        time.sleep(delay)
        waited += delay
        delay = min(delay * 2, 900)

def metrika_json(method: str, url: str, request_headers: dict[str, str], log_func: Callable[[str], None], key: str, params: dict | None = None) -> dict:
    """Запрос к API Метрики, который должен вернуть JSON с ключом `key`"""
    resp = metrika_request(method, url, request_headers, log_func, params)
    body = resp.json()
    if key not in body:
        raise Exception(f"Unexpected Metrika API response ({resp.status_code}) for {url}: {body}")
    return body[key]

def discard_requests(counter_id: str|int, ids: list[int], request_headers: dict[str, str], log_func: Callable[[str], None]):
    """Освободить место в лимите Logs API: готовые запросы очищаем, ещё не готовые отменяем"""
    for id_val in ids:
        try:
            resp = rq.post(urls.clean(counter_id, id_val), headers=request_headers, timeout=60)
            if resp.status_code != 200:
                resp = rq.post(urls.cancel(counter_id, id_val), headers=request_headers, timeout=60)
            log_func(f"DISCARDED REQUEST #{id_val}, STATUS = {resp.status_code}")
        except Exception as exc:
            log_func(f"ERROR DISCARDING REQUEST #{id_val}: {exc}")

def fit_dates(
    counter_id: str|int,
    request_headers: dict[str, str],
    sources: dict[str, list[list[tuple[str, str, str]]]],  # source -> части полей, как уходят в запросы
    date1: str,
    date2: str,
    log_func: Callable[[str], None],
    safety: float = 0.8,
) -> str:
    """Подобрать date2 так, чтобы запросы одной атрибуции влезли в лимит Logs API.

    На каждую атрибуцию скрипт создаёт сразу все части полей с одинаковыми датами,
    и их суммарный размер не должен превышать свободный лимит счётчика
    (log_request_sum_max_size - log_request_sum_size, обычно 10 ГБ).
    Размер оцениваем через logrequests/evaluate и делим отрезок пополам, пока не влезет."""
    start = dt.date.fromisoformat(date1)
    end = dt.date.fromisoformat(date2)

    def fits(last: dt.date) -> bool:
        for source, parts in sources.items():
            total = 0
            limit = None
            for p in parts:
                ev = metrika_json('GET', urls.evaluate(counter_id), request_headers, log_func, 'log_request_evaluation', {
                    'date1': start.isoformat(),
                    'date2': last.isoformat(),
                    'source': source,
                    'fields': ','.join(metrika_fields(p)),
                })
                if not ev['possible']:
                    return False
                total += ev['expected_size']
                limit = ev['log_request_sum_max_size'] - ev['log_request_sum_size']
            if limit is not None and total > limit * safety:
                log_func(f"EVALUATE {source} {start}..{last}: {total / 1e9:.2f} GB > {limit * safety / 1e9:.2f} GB")
                return False
        return True

    while not fits(end):
        if end <= start:
            raise Exception(f"Even one day {start} does not fit into Logs API limit")
        end = start + (end - start) // 2

    if end.isoformat() != date2:
        log_func(f"SHRINKED DATES TO {date1}..{end.isoformat()} (was ..{date2})")

    return end.isoformat()

def check_request_status(status: str):
    """Проверить статус запроса
    Вернёт `None` при ошибке"""
    success = ['processed']
    wait = ['created']

    if status in success:
        return True
    elif status in wait:
        return False
    
    return None

def join_temp_tables(main_table_name: str, table_names: list[str], tables_fields: list[list[tuple[str, str, str]]], primary_key: str, bucket: int | None = None, num_buckets: int | None = None):
    """Получить запрос объединения временных таблиц с опциональной бакетизацией по ключу.
    При указании bucket/num_buckets обе стороны JOIN фильтруются через cityHash64(pk) % N = bucket,
    что ограничивает память JOIN."""
    col_list: list[str] = []
    for l in tables_fields:
        for p in table_fields(l):
            col_list.append(p)

    aliases = [f"t{i}" for i in range(len(table_names))]

    select_parts: list[str] = []
    for alias, fields in zip(aliases, tables_fields):
        for field in fields:
            select_parts.append(f"{alias}.{field[2]} AS {field[2]}")

    where = ""
    if bucket is not None and num_buckets is not None:
        where = f" WHERE cityHash64({primary_key}) % {num_buckets} = {bucket}"

    from_clause = f"(SELECT * FROM {table_names[0]}{where}) AS {aliases[0]}"
    for i in range(1, len(table_names)):
        from_clause += f" JOIN (SELECT * FROM {table_names[i]}{where}) AS {aliases[i]}"
        from_clause += f" ON {aliases[i-1]}.{primary_key} = {aliases[i]}.{primary_key}"

    return f"INSERT INTO TABLE {main_table_name} ({', '.join(col_list)}) SELECT {', '.join(select_parts)} FROM {from_clause}"

def transform_enum(text: bytes):
    enum = [
        'view_item_list',
        'click',
        'detail',
        'add',
        'purchase',
        'remove',
    ]

    for s in enum:
        pattern = f"(\\[|,){s}".encode()
        repl = f"\\g<1>'{s}'".encode()
        text = re.sub(pattern, repl, text)

    return text

def default_tsv_value(ch_type: str):
    """Получить TSV-значение по умолчанию для типа clickhouse"""
    if ch_type.startswith('Nullable('):
        return '\\N'
    if ch_type.startswith('Array('):
        return '[]'
    if ch_type == 'String':
        return ''
    if ch_type == 'Date':
        return '1970-01-01'
    if ch_type == 'DateTime':
        return '1970-01-01 00:00:00'
    return '0'

def normalize_tsv_value(ch_type: str, value: str):
    """Нормализовать TSV-значение под тип clickhouse"""
    stripped = value.strip()

    if ch_type.startswith('Array('):
        if stripped.startswith('['):
            return stripped
        return '[]'

    if ch_type.startswith('Nullable('):
        if stripped == '' or stripped == '\\N':
            return '\\N'
        return stripped

    if ch_type == 'String':
        return value

    if stripped == '':
        return default_tsv_value(ch_type)

    return stripped

def insert_data(*args, **kwargs):
    """Обёртка над _insert_data: если импорт упал, убираем из Метрики созданные,
    но не очищенные запросы — иначе они занимают лимит Logs API (10 ГБ) и следующий
    запуск получит «The requested log is too big»."""
    pending_ids: list[int] = []
    try:
        _insert_data(*args, **kwargs, pending_ids=pending_ids)
    except BaseException:
        if pending_ids:
            a = inspect.signature(_insert_data).bind_partial(*args, **kwargs).arguments
            discard_requests(a['counter_id'], pending_ids, a['request_headers'], a['log_func'])
        raise

def _insert_data(
    attributions: list[str],
    source: str, # hits или visits
    params: list[list[tuple[str, str, str]]],
    date1: str,
    date2: str,
    counter_id: str|int,
    request_headers: dict[str, str], # Обязательно должен быть токен OAuth
    main_table_prefix: str,
    insert_client: cc.Client,
    join_client: cd.Client,
    orig_params: list[list[tuple[str, str, str]]],
    temp_primary_key: str,
    log_func: Callable[[str], None],
    pending_ids: list[int],  # созданные и ещё не очищенные запросы — для уборки при ошибке
):
    """Основная функция выгрузки данных.
    Я (а точнее братишка клод) сделал обработку данных в скрипте,
    потому что кликхаусу не хватало оперативной памяти для объединения всех частей запроса от метрики"""
    main_table_names = list(get_table_names(main_table_prefix, attributions))

    # Гарантируем compact-формат для основных таблиц
    # for t in main_table_names:
    #     join_client.execute(
    #         f"ALTER TABLE {t} MODIFY SETTING "
    #         f"min_bytes_for_wide_part = 10000000000, "
    #         f"min_rows_for_wide_part = 1000000000"
    #     )

    # Строим упорядоченный список всех колонок основной таблицы
    all_cols: list[str] = []
    seen_cols: set[str] = set()
    for param_set in orig_params:
        for p in param_set:
            col = p[2]
            if col not in seen_cols:
                all_cols.append(col)
                seen_cols.add(col)

    col_defaults: dict[str, str] = {}
    col_types: dict[str, str] = {}
    for param_set in orig_params:
        for _, ch_type, col in param_set:
            if col not in col_defaults:
                col_defaults[col] = default_tsv_value(ch_type)
                col_types[col] = ch_type

    for attr_num, attr in enumerate(attributions):
        log_func('ATTRIBUTION ' + attr)
        ids: list[int] = []

        for p in params:
            request_params = {
                'date1': date1,
                'date2': date2,
                'source': source,
                'fields': ','.join(metrika_fields(p)),
                'attribution': attr
            }

            log_request = metrika_json('POST', urls.create(counter_id), request_headers, log_func, 'log_request', request_params)
            ids.append(log_request['request_id'])
            pending_ids.append(log_request['request_id'])

        log_func('CREATED REQUESTS' + str(ids))

        # Проверяем все запросы раз в 30 секунд: квота API общая на токен, частый опрос её съедает
        while True:
            ready = True
            for id in ids:
                status = metrika_json('GET', urls.check(counter_id, id), request_headers, log_func, 'log_request')['status']

                checked = check_request_status(status)
                if checked is None:
                    raise Exception(f"Error processing logs request #{id}: status {status}")

                ready = ready and checked

            if ready:
                break
            time.sleep(30)

        log_func('ALL READY')

        sorted_tmp_files: list[tuple[str, list[str], int]] = []  # (path, ch_cols, pk_pos)
        tmp_paths: set[str] = set()  # все временные файлы, требующие очистки
        output_f = None

        try:
            # Скачиваем каждый param split в отдельный файл и сортируем по pk
            for i, id_val in enumerate(ids):
                ch_cols = table_fields(params[i])
                skipped_rows = 0

                if temp_primary_key not in ch_cols:
                    raise Exception(f"Primary key {temp_primary_key} not found in params[{i}]")
                pk_pos = ch_cols.index(temp_primary_key)

                raw_f = tmp.NamedTemporaryFile('wb', suffix='.tsv', delete=False)
                raw_path = raw_f.name
                tmp_paths.add(raw_path)
                try:
                    parts_count = len(metrika_json('GET', urls.check(counter_id, id_val), request_headers, log_func, 'log_request')['parts'])

                    for part in range(parts_count):
                        log_func(f"DOWNLOADING REQUEST #{id_val} PART #{part}")
                        downloaded = metrika_request('GET', urls.download(counter_id, id_val, part), request_headers, log_func)
                        # Без этой проверки текст ошибки ушёл бы в разбор как данные и молча отбросился бы
                        if downloaded.status_code != 200:
                            raise Exception(f"Error downloading request #{id_val} part #{part}: HTTP {downloaded.status_code} {downloaded.text[:300]}")

                        # По каким-то причинам в метрике есть и нормальные запятые
                        # И экранированные, из-за этого парсер кликхауса ломается
                        text = downloaded.content.replace(b"\\'", b"'")

                        # В колонке eventsProductType приходит массив строк без кавычек
                        # Приходится регулярными выражениями добалять им кавычки
                        text = transform_enum(text)

                        nl_pos = text.find(b'\n')
                        if nl_pos == -1:
                            continue

                        for line_bytes in text[nl_pos + 1:].split(b'\n'):
                            if not line_bytes.strip():
                                continue
                            values = line_bytes.decode('utf-8').split('\t')
                            if len(values) != len(ch_cols):
                                skipped_rows += 1
                                continue
                            raw_f.write(line_bytes + b'\n')

                    raw_f.flush()
                finally:
                    raw_f.close()

                if skipped_rows > 0:
                    log_func(f"SKIPPED {skipped_rows} MALFORMED ROWS IN REQUEST #{id_val}")

                sorted_path = raw_path + '.sorted'
                tmp_paths.add(sorted_path)
                subprocess.run(
                    ['sort', '-t', '\t', f'-k{pk_pos + 1},{pk_pos + 1}', '-o', sorted_path, raw_path],
                    check=True
                )
                os.unlink(raw_path)
                tmp_paths.discard(raw_path)
                sorted_tmp_files.append((sorted_path, ch_cols, pk_pos))

                resp = metrika_request('POST', urls.clean(counter_id, id_val), request_headers, log_func)
                if resp.status_code == 200:
                    log_func(f"CLEANED REQUEST #{id_val}")
                    pending_ids.remove(id_val)
                else:
                    log_func(f"ERROR CLEANING REQUEST #{id_val}, STATUS = {resp.status_code}")

            # Merge-sort отсортированных файлов по pk — в памяти одновременно по 1 строке из каждого файла
            def iter_sorted_tsv(path: str):
                with open(path, 'r', encoding='utf-8') as fh:
                    for line in fh:
                        line = line.rstrip('\n')
                        if line:
                            yield line.split('\t')

            col_lists = [ch_cols for _, ch_cols, _ in sorted_tmp_files]
            pk_positions = [pk_pos for _, _, pk_pos in sorted_tmp_files]
            seq = itertools.count()

            def make_tagged(it, idx):
                for row in it:
                    yield (row[pk_positions[idx]], idx, next(seq), row)

            file_iters = [iter_sorted_tsv(path) for path, _, _ in sorted_tmp_files]
            merged_iter = heapq.merge(*[make_tagged(it, i) for i, it in enumerate(file_iters)])

            output_f = tmp.NamedTemporaryFile('w', suffix='.merged.tsv', delete=False, encoding='utf-8')
            tmp_paths.add(output_f.name)

            rows_count = 0
            normalized_values = 0
            current_pk: str | None = None
            current_row: dict[str, str] = {}

            for pk_val, file_idx, _, values in merged_iter:
                if pk_val != current_pk:
                    if current_pk is not None:
                        output_f.write('\t'.join(current_row[col] for col in all_cols) + '\n')
                        rows_count += 1
                    current_pk = pk_val
                    current_row = {col: col_defaults[col] for col in all_cols}
                for col, val in zip(col_lists[file_idx], values):
                    normalized = normalize_tsv_value(col_types[col], val)
                    if normalized != val:
                        normalized_values += 1
                    current_row[col] = normalized

            if current_pk is not None:
                output_f.write('\t'.join(current_row[col] for col in all_cols) + '\n')
                rows_count += 1

            output_f.flush()
            output_f.close()

            if normalized_values > 0:
                log_func(f"NORMALIZED {normalized_values} EMPTY VALUES FOR {main_table_names[attr_num]}")

            log_func(f"MERGED {rows_count} ROWS ON DISK, IMPORTING INTO {main_table_names[attr_num]}")

            insert_settings = {
                'async_insert': 0,
                'max_insert_block_size': 10000,
                'max_compress_block_size': 65536,
            }

            join_client.execute("SYSTEM STOP MERGES")
            for _ in range(60):
                result = join_client.execute("SELECT count() FROM system.merges")
                if result[0][0] == 0:
                    break
                time.sleep(2)

            try:
                insert_file(insert_client, main_table_names[attr_num], output_f.name, 'TSV', all_cols, settings=insert_settings)
            finally:
                join_client.execute("SYSTEM START MERGES")

            log_func(f"IMPORTED {rows_count} ROWS INTO {main_table_names[attr_num]}")
            try:
                join_client.execute(
                    f"OPTIMIZE TABLE {main_table_names[attr_num]}",
                    settings={'max_execution_time': 1800}
                )
                log_func(f"OPTIMIZED {main_table_names[attr_num]}")
            except Exception as exc:
                log_func(f"SKIPPED OPTIMIZE FOR {main_table_names[attr_num]}: {exc}")

        finally:
            if output_f is not None and not output_f.closed:
                output_f.close()
            for path in tmp_paths:
                try:
                    os.unlink(path)
                except FileNotFoundError:
                    pass

