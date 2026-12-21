# ITMO-TimeSeriesDB

Собственная time-series база данных на Java 21 (упрощённый аналог Prometheus TSDB).

## Сборка

```
./gradlew build
```

## Quick start

Нужны Docker с `docker compose` для сервера и JDK 21 для сборки без Docker.

```
cd docker
docker compose up -d --build            # TSDB на localhost:2222, генератор нагрузки, Prometheus, Grafana на :3000
docker compose ps                       # STATUS: Up (healthy)
grpcurl -plaintext localhost:2222 list  # tsdb.v1.TimeSeriesService, grpc.health.v1.Health, ...
```

Остановить: `docker compose stop` (сервер дописывает WAL и закрывает блоки). Данные лежат в томах
`tsdb-data` и `grafana-data` и переживают перезапуски, `docker compose down -v` удаляет их вместе с томами.

Если `grpcurl` не установлен, можно взять образ: `docker run --rm --network host fullstorydev/grpcurl
-plaintext localhost:2222 list` (на macOS и Windows вместо `localhost` — `host.docker.internal`).

Без Docker:

```
./gradlew :tsdb-server:installDist
TSDB_DATA_DIR=./data tsdb-server/build/install/tsdb-server/bin/tsdb-server
```

| Модуль | Что внутри |
|---|---|
| `tsdb-core` | движок БД: все пакеты из таблицы ниже |
| `tsdb-proto` | `tsdb.proto` и сгенерированные из него классы и gRPC-stub'ы |
| `tsdb-server` | gRPC-сервер поверх фасада, `ServerConfig` |
| `tsdb-cli` | клиент для записи, чтения и нагрузки |
| `buildSrc` | общие настройки Gradle для всех модулей (`tsdb.java-conventions`) |
| `docker/` | `Dockerfile`, `docker-compose.yml`, конфиги Prometheus и Grafana |

Сервер настраивается переменными окружения, в compose — блок `environment`:

| Переменная | По умолчанию | Что задаёт |
|---|---|---|
| `TSDB_PORT` | `2222` | порт gRPC |
| `TSDB_DATA_DIR` | `data`, в образе `/data` | каталог с WAL и блоками |
| `TSDB_BLOCK_RANGE_MS` | `7200000` (2 ч) | окно блока |
| `TSDB_RETENTION_MS` | `2592000000` (30 дней) | срок хранения блоков, `0` — хранить вечно |
| `TSDB_WAL_SYNC_INTERVAL_MS` | `100` | fsync WAL раз в N мс, `0` — на каждую запись |
| `TSDB_COMPACTION_INTERVAL_MS` | `60000` | период фонового сброса head, компакции и retention, `0` — выключено |
| `JAVA_OPTS` | в образе `-XX:MaxRAMPercentage=75` | флаги JVM |

## Example usage

Через `grpcurl` (reflection на сервере включён, `.proto` передавать не нужно):

```
# записать две точки серии cpu_usage{host="web-1"}
grpcurl -plaintext -d '{"series":[{
    "labels":[{"name":"__name__","value":"cpu_usage"},{"name":"host","value":"web-1"}],
    "samples":[{"timestamp_ms":1760000000000,"value":0.41},{"timestamp_ms":1760000015000,"value":0.43}]}]}' \
  localhost:2222 tsdb.v1.TimeSeriesService/Write
# {"accepted": "2"}

# сырые точки
grpcurl -plaintext -d '{"matchers":[{"name":"__name__","value":"cpu_usage"}],
    "start_ms":0,"end_ms":9999999999999}' \
  localhost:2222 tsdb.v1.TimeSeriesService/Query

# среднее по каждому host в окнах по минуте; type: EQ (по умолчанию), NEQ, RE, NRE
grpcurl -plaintext -d '{"matchers":[{"name":"__name__","value":"cpu_usage"},{"type":"RE","name":"host","value":"web-.*"}],
    "start_ms":1760000000000,"end_ms":1760000060000,"aggregation":"AVG","group_by":["host"],"step_ms":60000}' \
  localhost:2222 tsdb.v1.TimeSeriesService/Query

grpcurl -plaintext localhost:2222 tsdb.v1.TimeSeriesService/LabelNames
grpcurl -plaintext -d '{"name":"host"}' localhost:2222 tsdb.v1.TimeSeriesService/LabelValues
grpcurl -plaintext localhost:2222 tsdb.v1.TimeSeriesService/GetStats   # серии, блоки, точки в head, байты на диске
grpcurl -plaintext localhost:2222 tsdb.v1.TimeSeriesService/Flush      # сбросить head в блок
```

Через CLI:

```
./gradlew :tsdb-cli:installDist
alias tsdb-cli=tsdb-cli/build/install/tsdb-cli/bin/tsdb-cli

tsdb-cli --addr localhost:2222 write 'cpu_usage{host="web-1"}' 0.42     # ts = сейчас
tsdb-cli query 'cpu_usage{host=~"web-.*"}' --start -1h --agg avg --by host --step 1m
tsdb-cli load --series 1000 --interval 15s --duration 10m                # генератор нагрузки
tsdb-cli stats
```

Ещё полезное для демо:

```
tsdb-cli load --series 1000 --duration 6h --fast   # точки за последние 6 часов, без пауз (~10 с)
tsdb-cli load --series 200 --duration 0            # писать в реальном времени до Ctrl-C
tsdb-cli labels                                    # имена лейблов
tsdb-cli labels host                               # значения лейбла host
tsdb-cli flush                                     # сбросить head в блок на диске
tsdb-cli help query                                # все опции команды
```

Адрес можно задать один раз: `export TSDB_ADDR=localhost:2222`. Ошибки сервера печатаются одной
строкой (`error: INVALID_ARGUMENT: ...`) с кодом выхода 2; `write` возвращает 1, если точку отклонили
как out-of-order.

Подтверждённые записи переживают `kill -9`: после рестарта сервер поднимает их из WAL.

```
cd docker
docker compose kill          # SIGKILL, shutdown hook не успевает
docker compose up -d
tsdb-cli query 'cpu_usage{host=~"web-.*"}' --start -1h --agg avg --by host   # данные на месте
```

## Grafana

```
cd docker
export GRAFANA_ADMIN_PASSWORD='придумайте-пароль'
docker compose up -d --build
```

Grafana — `http://<хост>:3000`, логин `admin` и пароль из `GRAFANA_ADMIN_PASSWORD`; дашборд
«TSDB — CPU по хостам» открывается сразу. Генератор `loadgen` при старте пишет 6 часов истории,
дальше по точке на серию каждые 15 с.

```mermaid
---
config:
  htmlLabels: false
  flowchart:
    htmlLabels: false
    padding: 12
---
flowchart LR
    loadgen["loadgen<br/>tsdb-cli load"] -->|"gRPC WriteStream"| tsdb[("tsdb<br/>наша БД")]
    grafana["Grafana<br/>:3000"] -->|"PromQL"| prom["Prometheus<br/>только исполняет PromQL"]
    prom -->|"remote read<br/>POST /api/v1/read"| tsdb
```

Свой PromQL мы не пишем: Prometheus получает от БД сырые точки по matchers и диапазону
(`POST /api/v1/read`, protobuf + snappy, включается `TSDB_HTTP_PORT`) и сам считает `avg by`,
`rate`, `topk` и остальное. Своих данных у Prometheus нет.

| Переменная | По умолчанию | Что задаёт |
|---|---|---|
| `GRAFANA_ADMIN_PASSWORD` | — (обязательна) | пароль `admin` в Grafana |
| `GRAFANA_ADMIN_USER` | `admin` | логин администратора |
| `GRAFANA_PORT` | `3000` | порт Grafana на хосте |
| `LOAD_SERIES` | `40` | сколько серий пишет `loadgen` (по 4 ядра на хост) |
| `GRPC_BIND` | `127.0.0.1` | на каком адресе хоста слушает gRPC TSDB, `0.0.0.0` — открыть в сеть |

Для сервера:
- наружу открыт только порт Grafana. gRPC TSDB без авторизации, поэтому по умолчанию слушает только
  `127.0.0.1:2222` (CLI с самого сервера работает); Prometheus и HTTP TSDB — только внутри сети compose;
- анонимный вход и регистрация в Grafana выключены; для HTTPS ставьте перед Grafana reverse proxy
  (nginx, Caddy) — порт 3000 тогда тоже лучше закрыть файрволом;
- данные — в томах `tsdb-data` и `grafana-data`, переживают `down`/`up` (удаляет только `down -v`).

Ограничение remote read: Prometheus не отдаёт через него списки значений лейблов, поэтому в
браузере метрик Grafana пусто — запросы пишутся руками (`cpu_usage{host="host-0001"}`), а переменная
`host` в дашборде берётся запросом `query_result(count by (host) (cpu_usage))`. И любой селектор
должен содержать хотя бы одно `=` (обычно имя метрики): `{__name__=~"cpu.*"}` БД отклонит.

## Лаба 4: репликация

Кластер включается, если задан `TSDB_NODE_ID`. Без него сервер работает как раньше, в одиночном режиме.

```
cd docker
docker compose -f docker-compose.replica.yml up -d --build
# n1: localhost:2222 (leader), n2: localhost:2223, n3: localhost:2224 (followers)

tsdb-cli --addr localhost:2222 write 'cpu_usage{host="web-1"}' 0.42
tsdb-cli --addr localhost:2224 query 'cpu_usage{host="web-1"}' --start -1h
tsdb-cli --addr localhost:2222 cluster-state
```

Запись на фолловер возвращает `FAILED_PRECONDITION` и metadata `leader-addr`; CLI `write` и `load`
один раз повторяют запрос на этом адресе. Чтение доступно на любом узле, но фолловер может отставать.
`cluster-state` показывает подключение, применённую WAL-позицию и `lag_ms`.

Режим `TSDB_REPLICATION_MODE=async` подтверждает запись после локального WAL: если лидер сразу умрёт,
последние записи могут отсутствовать на фолловерах. `semi-sync` ждёт `TSDB_REPLICATION_MIN_ACKS`
подтверждений не дольше `TSDB_REPLICATION_ACK_TIMEOUT_MS`. При таймауте клиент получает
`DEADLINE_EXCEEDED`, но запись уже остаётся в WAL лидера и реплицируется позже; её повтор может быть
отклонён как out-of-order.

Ручной failover (старого лидера перед этим обязательно останавливаем):

```
docker compose -f docker-compose.replica.yml stop n1
tsdb-cli --addr localhost:2223 promote
tsdb-cli --addr localhost:2224 set-leader --leader-id n2 --leader-addr n2:2222
tsdb-cli --addr localhost:2223 write 'cpu_usage{host="web-1"}' 0.43
```

Не подтверждённые старым лидером записи теряются. Вернувшийся старый лидер нельзя запускать с ролью
`leader`: его нужно перевести в `follower` и переключить на нового лидера. После смены лидера фолловер
повторно читает WAL нового лидера с начала, а дубли точек пропускает. Если нужный WAL уже удалён,
требуется ручное копирование каталога данных; автоматический snapshot/full resync не реализован.

### Автоматический выбор лидера

Включается `TSDB_AUTO_ELECTION=true` и требует минимум три записи в `TSDB_PEERS`
(`n1=n1:2222,n2=n2:2222,n3=n3:2222`). После `TSDB_ELECTION_FAILURE_TIMEOUT_MS` недоступности лидера
узлы опрашивают друг друга каждые `TSDB_ELECTION_POLL_INTERVAL_MS`. При доступном большинстве выбирается
узел с наибольшей применённой позицией; при равенстве — с наименьшим `node_id`. Остальные получают
`SetLeader` и переподключаются.

Это учебный best-effort вариант из задания, не Raft: нет согласованных сроков, fencing и защиты от всех
сетевых разделений. Старый лидер может продолжать принимать записи в своей части сети, поэтому split-brain
всё ещё возможен. Для производственного автоматического failover нужен Raft/ZooKeeper и fencing.

Конфигурацию можно также хранить в YAML (`TSDB_NODE_CONFIG=/path/node.yaml`): поля `node_id`, `role`,
`listen`, `leader_addr`, `replication`, `peers`, `election`. Переменные `TSDB_*` имеют приоритет над файлом.

## Лаба 5. Шардирование

Клиент подключается к роутеру на `localhost:2222`. В [конфигурации](docker/router.yml)
три шарда. У `s0` есть асинхронная реплика. Роутер запускается из того же образа,
что и узлы, через `org.tsdb.cluster.RouterMain`. Для запуска из корня проекта
освободите порт 2222 и выполните команды в Bash.

```bash
cd docker
export COMPOSE_FILE=docker-compose.shard.yml
docker compose build router
docker compose up -d --wait
docker compose exec router /cli/bin/tsdb-cli load --series 3000 --duration 1m --fast
for node in shard0-n1 shard0-n2 shard1-n1 shard2-n1 router; do
  echo "$node"
  docker compose exec -T router /cli/bin/tsdb-cli --addr "$node:2222" stats
done
docker compose exec router /cli/bin/tsdb-cli query 'cpu_usage{host="host-0001"}' --start -1h --agg avg --by host
```

На пустых томах за четыре такта роутер принял 12 000 точек без отказов.
Реплика получила те же 949 серий, что и лидер. В общую статистику входит один узел каждого шарда.

| Шард | Серии | Точки |
| --- | ---: | ---: |
| s0 | 949 | 3 796 |
| s1 | 1 036 | 4 144 |
| s2 | 1 015 | 4 060 |

### Распределение и добавление шарда

Ключ серии — имя метрики со всеми лейблами в порядке `Labels.canonical()`.
Разбиение по времени направило бы все свежие точки на один узел. Здесь серия попадает
на ближайший по часовой стрелке виртуальный узел кольца. У каждого шарда 128 таких узлов.
Точки одной серии хранятся вместе, пока состав кольца постоянен.

Чтобы добавить шард, запустите его, добавьте адрес и новый уникальный идентификатор
в `router.yml` и пересоздайте роутер командой `docker compose up -d --force-recreate router`.
Сохраните идентификаторы остальных шардов и число виртуальных узлов. При переходе с трёх
шардов на четыре примерно четверть серий получит нового владельца. Только новые записи
этих серий пойдут на четвёртый шард. История останется на прежних узлах. Роутер читает
все шарды и объединяет точки до агрегации. Сумма `stats.series` может учитывать одну
серию дважды. Удаление старого шарда без переноса данных сделает его историю недоступной.

### Отказы и ограничения

- При отказе шарда запись на остальные шарды сохраняется. Клиент получает `UNAVAILABLE`
  с идентификатором шарда. Повтор всей пачки может увеличить `rejected`, поскольку узел
  отклоняет точки с временем, меньшим или равным последнему для этой серии.
- Для `WriteStream` роутер делит каждую входную пачку по шардам и держит по одному потоку
  на каждый задействованный шард. Оборванный поток клиент открывает заново.
- Если недоступны все узлы одного шарда, запрос завершается с `UNAVAILABLE`.
  Чтение с реплики может вернуть устаревшие данные. Лимит запроса — миллион сырых точек.
- Смена лидера в паре узлов выполняется вручную. Перед остановкой лидера проверьте,
  что реплика догнала его по WAL. После повышения реплики обычный `Write` через роутер
  обнаружит нового лидера и повторит запись один раз. Для этого кольца серия
  `cpu_usage{host="web-4"}` принадлежит `s0`.

```bash
docker compose exec shard0-n2 /cli/bin/tsdb-cli cluster-state
docker compose stop shard0-n1
docker compose exec shard0-n2 /cli/bin/tsdb-cli promote
docker compose exec router /cli/bin/tsdb-cli write 'cpu_usage{host="web-4"}' 0.43
docker compose exec router /cli/bin/tsdb-cli query 'cpu_usage{host="web-4"}' --start -1h
docker compose down
unset COMPOSE_FILE
```

После смены лидера обновите роли, адрес лидера и список реплик в конфигурации перед
повторным запуском с сохранёнными томами. Старый лидер должен вернуться как фолловер.

## Пакеты и владельцы

| Пакет | Что внутри | Владелец |
|---|---|---|
| `org.tsdb.model` | Labels, Sample, Series, Matcher, Query, исключения | B |
| `org.tsdb.encoding` | BitWriter/BitReader, Chunk, Gorilla | A |
| `org.tsdb.index` | SeriesRegistry, InvertedIndex, Postings | B |
| `org.tsdb.wal` | Write-ahead log | A |
| `org.tsdb.head` | In-memory head | B |
| `org.tsdb.block` | Блоки на диске | A |
| `org.tsdb.compact` | Компакция, retention | A |
| `org.tsdb.query` | Queryable, QueryEngine, агрегации | B |
| `org.tsdb.db` | Фасад TimeSeriesDB, DbOptions | C |

A — Storage, B — Index & Query, C — API & Infra.

## Лаба 2

БД — библиотека внутри Java-процесса: открыл каталог, пишешь, читаешь, закрыл, открыл снова — данные
на месте. Сети пока нет (она в лабе 3).

### Компоненты

```mermaid
---
config:
  htmlLabels: false
  flowchart:
    htmlLabels: false
    padding: 12
---
flowchart TB
    user(["Код пользователя / тесты / Demo"]) --> db

    subgraph facade["Фасад · C"]
        db["LocalTimeSeriesDB<br/>append · query · flush · compact"]
    end

    db -->|"1. сначала журнал"| wal
    db -->|"2. потом память"| head
    db -->|"запрос"| engine
    db -->|"сброс / компакция / retention"| blocks

    subgraph memory["Память"]
        head["MemHead · B<br/>свежие данные ~2 ч"]
        reg["MemSeriesRegistry · B<br/>labels ↔ id"]
        idx["MemInvertedIndex · B<br/>лейбл → id серий"]
        head --- reg
        head --- idx
    end

    subgraph disk["Диск"]
        wal[("FileWal · A<br/>wal/")]
        blocks[("FileBlockWriter / Reader · A<br/>blocks/")]
    end

    engine["DefaultQueryEngine · B<br/>select → chunks → агрегация"]
    engine -->|"Queryable"| head
    engine -->|"Queryable"| blocks

    gorilla["GorillaCodec · A<br/>сжатие ~1-6 байт/точку"]
    head -.->|"chunk'и по 120 точек"| gorilla
    blocks -.-> gorilla
```

Главная идея: `Head` и `Block` реализуют один интерфейс `Queryable`, поэтому `QueryEngine` читает
память и диск одинаково и не знает, где лежат данные. В лабе 5 так же подключится удалённый шард.

### Путь записи

```mermaid
sequenceDiagram
    participant U as Клиент
    participant DB as LocalTimeSeriesDB
    participant W as WAL (диск)
    participant R as Registry + Index
    participant H as MemHead

    U->>DB: append(cpu_usage{host="web-1"}, ts, 0.42)
    DB->>DB: проверка порядка: ts > последней точки серии?
    DB->>R: getOrCreate(labels)
    alt новая серия
        R-->>DB: id = 7
        DB->>W: SeriesCreated(7, labels)
        DB->>R: index.add(7, labels)
    else серия уже есть
        R-->>DB: id = 7
    end
    DB->>W: Samples [(7, ts, 0.42)]
    Note over W: fsync раз в 100 мс<br/>(или на каждую запись)
    DB->>H: append(7, ts, 0.42)
    Note over H: открытый Gorilla-chunk серии +1 точка<br/>120 точек → chunk закрывается, открывается новый
```

Порядок «журнал → память» гарантирует: всё, что попало в память, уже есть на диске в WAL и переживёт падение.

### Путь чтения

Запрос: `avg cpu_usage{host=~"web-.*"} by (host)` за последний час.

```mermaid
---
config:
  htmlLabels: false
  flowchart:
    htmlLabels: false
    padding: 12
---
flowchart LR
    q["Query<br/>matchers + [start, end]<br/>+ AVG by host"] --> pick{"Какие источники<br/>пересекают<br/>[start, end]?"}
    pick -->|"нет"| skip["Блоки 08-10, 10-12<br/>даже не открываются"]
    pick -->|"да"| src["Блок 12-14 и Head"]
    src --> sel["select(matchers)<br/>инвертированный индекс:<br/>пересечение списков id"]
    sel --> lab["labels(id)<br/>склейка серий из разных<br/>источников по Labels"]
    lab --> ch["chunks(id, start, end)<br/>только chunk'и,<br/>пересекающие диапазон"]
    ch --> dec["Gorilla: распаковка<br/>стоп на ts > end"]
    dec --> agg["Группировка по host<br/>Aggregator AVG на окно"]
    agg --> res["QueryResult<br/>host=web-1 → 0.43<br/>host=web-2 → 0.79"]
```

Как индекс находит серии (`select`):

```
__name__="cpu_usage"  → [1, 2, 3, 4]
host=~"web-.*"        → union([1, 2, 5], [3]) = [1, 2, 3, 5]
                         ─────────────────────────────────────
пересечение           → [1, 2, 3]        ← chunk'и остальных серий не читаются вовсе
```

### Жизнь данных: память → блок → компакция → удаление

```mermaid
sequenceDiagram
    participant BG as Фоновая задача (раз в 60 с) / flush()
    participant H as MemHead
    participant B as blocks/
    participant W as WAL

    BG->>H: head покрывает > 1.5 окна (окно = 2 ч)?
    BG->>H: truncate(upTo)
    H-->>BG: снимок: все точки < upTo
    Note over H: chunk, пересекающий upTo,<br/>разрезается на две части
    BG->>B: write → tmp/ULID, затем атомарный rename в blocks/ULID
    BG->>W: truncateBefore(upTo)
    Note over W: checkpoint серий, потом удаление<br/>сегментов, где все точки < upTo
    BG->>B: компакция: 3 блока одного уровня → 1 блок
    BG->>B: retention: блоки старше 30 дней → rm -r
```

Разрезка chunk'а на границе блока (`upTo = 1000`):

```
серия web-1:   [100 ··· 400]  [500 ··· 900]  [950 ··· 1100]  [1200 ··· 1500]
                    │              │           │       │            │
                 в блок         в блок      [950]   [1100]      остаётся
                                            в блок  в head      в head
```

Gorilla сжимает потоком, байты из середины chunk'а сами по себе ничего не значат, поэтому
пересекающий chunk распаковывается и упаковывается заново двумя кусками. Итог — строгое правило:
**в блоке всё < upTo, в head всё ≥ upTo**. На нём держится восстановление после падения.

### Что лежит на диске

```
data/
├── wal/                          журнал: страховка для данных из памяти
│   ├── 00000007                  сегменты по 8 МБ: [длина][crc32][запись]...
│   ├── 00000008                  ← активный, сюда дописываются записи
│   └── checkpoint.00000008       все серии (id + labels) — нужен после удаления старых сегментов
├── blocks/                       неизменяемые блоки, каждый — окно времени
│   ├── 01M4RKMBW0EV3J0TXWB8Z7NDDH/
│   │   ├── meta.json             minTime, maxTime, число серий/точек, уровень компакции
│   │   ├── index                 серии блока и ссылки на их chunk'и
│   │   └── chunks.bin            Gorilla-chunk'и подряд
│   └── 01M4RM2WZ0PA3VJB2YNQ0KJ047/
└── tmp/                          блок пишется сюда и атомарно переносится в blocks/
```

### Восстановление после падения

```mermaid
---
config:
  htmlLabels: false
  flowchart:
    htmlLabels: false
    padding: 12
---
flowchart LR
    start(["open(dataDir)"]) --> clean["Удалить tmp/<br/>(недописанные блоки)"]
    clean --> load["Открыть блоки из blocks/<br/>→ blocksMaxTime"]
    load --> cp["WAL: серии из checkpoint<br/>→ registry.restore(id, labels)"]
    cp --> seg["WAL: оставшиеся сегменты по порядку<br/>битый хвост → обрезать"]
    seg --> f{"ts точки ≤ blocksMaxTime?"}
    f -->|"да — уже в блоке"| drop["пропустить"]
    f -->|"нет"| app["head.append"]
    app --> ready(["БД готова, данные на месте"])
    drop --> ready
```

## Демо и бенчмарк

```
./gradlew demo                                  # 1000 серий за 4 часа → блок → запрос avg by host
./gradlew bench                                 # 1000 серий × 15 с × 24 ч = 5.76M точек
./gradlew bench -PbenchArgs="hours=2 warmup=0"  # быстрый прогон; ещё hosts, cores, stepMs, queries
```

Данные — `org.tsdb.bench.MetricsGenerator`: серии `cpu_usage{host, core}`, значение — случайное
блуждание в [0, 1] с шагом до ±0.02 и округлением до 0.01. 

Для Gorilla это неудобные данные:
значение меняется почти в каждой точке, а десятичные дроби после XOR дают много значащих бит.
Сценарий прогоняется 3 раза (2 — прогрев JIT), цифры по последнему прогону.

Результат (JDK 26, Windows 11, `./gradlew bench`):

| Метрика | Значение |
|---|---|
| Запись (`appendBatch` по 1000 точек, включая flush и compact) | ~815 000 точек/с (7.1 с на 5.76M) |
| Блоки на диске | 32.7 МБ = **5.68 байт/точку** (без сжатия — 16) |
| Весь каталог данных (с WAL и checkpoint'ом серий) | 32.8 МБ, сжатие 2.8x |
| Запрос avg by host за последний час по 100 сериям | ~3 мс (медиана из 50) |
