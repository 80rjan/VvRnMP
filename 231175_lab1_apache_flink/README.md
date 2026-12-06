# Домашна задача 1 – Binance трансакции со Apache Flink

Секоја трансакција (trade) на берзата Binance за 5 криптовалути (BTCUSDT, ETHUSDT, SOLUSDT, BNBUSDT,
XRPUSDT) на 15.10.2026 се пушта како поток во Kafka. Flink апликацијата ги процесира по **симбол**
(клуч) во event time и пишува два излеза во Kafka:

- **аналитички модул** – 1-минутни OHLCV свеќи по симбол (tumbling event-time прозорци) → `binance-candles`
- **event-driven модул** – аларми по симбол со состојба и тајмери (PUMP/DUMP, проверка по 5 минути
  дали движењето се одржало, whale трансакции) → `binance-alerts`

Бонус: dashboard во прелистувач кој ги чита двата topic-а во живо.

Документација (податоци, архитектура, модули, watermarks, споредба earliest/latest):
[`docs/dokumentacija.pdf`](docs/dokumentacija.pdf).

```
producer/producer.py      Python producer: CSV од zip → JSON во Kafka (забрзување + неред)
flink-app/                Maven проект, Flink 2.3 (Java 17)
  .../BinanceStreamingJob.java       main: извор, watermarks, двата модула, sink-ови
  .../analytics/                     CandleAggregate + CandleWindowFunction
  .../alerts/MarketAlertFunction.java  KeyedProcessFunction со состојба и тајмери
  .../io/                            Kafka извор/sink, JSON
dashboard/                Python (stdlib) + HTML, Server-Sent Events
tools/                    dump/споредба на излезите, скрипта за earliest/latest експериментот
download_data.sh          симнување на податоците
```

## Потребно

- Docker, Git
- Java 17 или понова (тестирано со OpenJDK 21) и Maven 3.9+
- Python 3.9+ и [uv](https://docs.astral.sh/uv/) (`brew install uv`). Без uv: `python3 -m venv .venv && .venv/bin/pip install -r requirements.txt`,
  па наместо `uv run X.py` → `.venv/bin/python X.py`.

## 1. Kafka

Од репозиториумот на предметот (Kafka на `localhost:9092`):

```sh
git clone https://github.com/stefanandonov/RNMP_homework1.git && cd RNMP_homework1
docker compose up -d --wait
```

## 2. Податоци

```sh
./download_data.sh                              # 5 симболи за 2026-10-15 во ./data (~88 MB)
./download_data.sh 2026-10-15 BTCUSDT ETHUSDT   # друг ден / други симболи
```

Извор: `https://data.binance.vision/data/spot/daily/trades/<SYMBOL>/<SYMBOL>-trades-<DATE>.zip`

## 3. Build

```sh
cd flink-app
mvn package            # тестови + target/binance-flink-1.0.jar (fat jar, Flink работи локално)
cd ..
```

## 4. Стартување (latest: апликацијата пред producer-от)

Три терминали, сите од коренот на проектот:

```sh
# 1) Flink апликацијата
java -jar flink-app/target/binance-flink-1.0.jar --offset latest

# 2) dashboard (опционално) → http://localhost:8050
uv run dashboard/dashboard.py

# 3) producer: 2 часа податоци (12:00–14:00 UTC), 1 час податоци = 1 минута
uv run producer/producer.py --start 12:00 --minutes 120 --speedup 60
```

Од IDE: main класа `mk.ukim.finki.rnmp.BinanceStreamingJob`, аргументи `--offset latest`.

## 5. Earliest: податоците се веќе во topic-от

```sh
java -jar flink-app/target/binance-flink-1.0.jar --offset earliest
java -jar flink-app/target/binance-flink-1.0.jar --offset earliest --bounded   # завршува на крајот на податоците
```

`--run-name X` ги пренасочува излезите во `binance-candles-X`, `binance-alerts-X`, `binance-late-X`
(за да се споредат две извршувања). Dashboard-от со истото: `uv run dashboard/dashboard.py --run-name X --from-beginning`.

Целиот експеримент earliest/latest (ги брише `binance-*` topic-ите, па: latest + producer, earliest,
earliest --bounded, споредба):

```sh
tools/compare_offsets.sh
```

## 6. Читање на излезите

```sh
# со скриптата од репозиториумот на предметот
./run.sh consume_messages.py binance-alerts
# или
uv run tools/dump_topic.py binance-candles runs/candles.jsonl
uv run tools/compare_runs.py runs/candles-latest.jsonl runs/candles-earliest.jsonl
```

## Topics

| Topic | Клуч | Содржина |
|---|---|---|
| `binance-trades` | симбол | влез: една трансакција (`symbol, tradeId, price, qty, quoteQty, isBuyerMaker, ts`), 3 партиции |
| `binance-candles` | симбол | 1-минутна свеќа: `open/high/low/close, changePct, rangePct, trades, volume, quoteVolume, vwap, takerBuyRatio, maxTradeQuote` |
| `binance-alerts` | симбол | `PUMP`, `DUMP`, `MOVE_SUSTAINED`, `MOVE_REVERTED`, `WHALE_BUY`, `WHALE_SELL` |
| `binance-late` | симбол | трансакции што стигнале откако нивниот прозорец е затворен (нормално празен) |

## Параметри

Producer (`uv run producer/producer.py --help`):

| Аргумент | Default | Значење |
|---|---|---|
| `--symbols` | 5-те симболи | листа одделена со запирка |
| `--date` | `2026-10-15` | ден на датотеките |
| `--start`, `--minutes` | цел ден | исечок од податоците (UTC), на пр. `--start 12:00 --minutes 120` |
| `--speedup` | `60` | секунди event time во една секунда (60 = 1 час/мин, 0 = без паузи) |
| `--late-prob` | `0.05` | дел од трансакциите што се праќаат со доцнење |
| `--max-delay` | `5` | најголемо доцнење во секунди event time |

Flink (`java -jar flink-app/target/binance-flink-1.0.jar --help`):

| Аргумент | Default | Значење |
|---|---|---|
| `--offset` | `latest` | `earliest` или `latest` |
| `--bounded` | исклучено | изворот застанува на offset-ите што се последни при стартување |
| `--max-out-of-orderness-ms` | `5000` | граница на watermark-от (≥ `--max-delay` на producer-от) |
| `--idle-timeout-ms` | `10000` | партиција без податоци толку долго не го задржува watermark-от (0 = исклучено) |
| `--window-minutes` | `1` | големина на прозорецот за свеќите |
| `--move-pct` / `--move-window-sec` | `0.5` / `60` | PUMP/DUMP: промена од барем 0.5% во 60 s |
| `--follow-up-sec` | `300` | тајмер за проверка по PUMP/DUMP |
| `--whale-usd` | `250000` | праг за whale трансакција (USDT) |
| `--parallelism` | `3` | паралелизам |
