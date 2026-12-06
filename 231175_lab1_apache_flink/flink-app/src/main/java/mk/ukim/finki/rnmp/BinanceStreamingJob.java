package mk.ukim.finki.rnmp;

import mk.ukim.finki.rnmp.alerts.MarketAlertFunction;
import mk.ukim.finki.rnmp.analytics.CandleAggregate;
import mk.ukim.finki.rnmp.analytics.CandleWindowFunction;
import mk.ukim.finki.rnmp.io.KafkaIO;
import mk.ukim.finki.rnmp.model.Alert;
import mk.ukim.finki.rnmp.model.Candle;
import mk.ukim.finki.rnmp.model.Trade;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.util.OutputTag;
import org.apache.flink.util.ParameterTool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Binance trades -> Flink -> Kafka.
 *
 * <pre>
 * binance-trades (key = symbol)
 *   -> event time + watermarks (bounded out-of-orderness)
 *   -> keyBy(symbol)
 *        -> analytics: 1-minute tumbling event-time windows, OHLCV candle -> binance-candles
 *                      trades that arrive after their window closed     -> binance-late
 *        -> event-driven: PUMP/DUMP + timed follow-up + WHALE alerts     -> binance-alerts
 * </pre>
 *
 * Run with {@code --offset earliest|latest}; see {@link #usage()} for all options.
 */
public class BinanceStreamingJob {

    private static final Logger LOG = LoggerFactory.getLogger(BinanceStreamingJob.class);

    public static void main(String[] args) throws Exception {
        ParameterTool p = ParameterTool.fromArgs(args);
        if (p.has("help")) {
            System.out.println(usage());
            return;
        }

        String bootstrap = p.get("bootstrap", "localhost:9092");
        String offset = p.get("offset", "latest");
        boolean bounded = p.has("bounded");
        // --run-name X writes to binance-candles-X etc., so two runs can be compared side by side.
        String suffix = p.has("run-name") ? "-" + p.get("run-name") : "";
        String inputTopic = p.get("input-topic", "binance-trades");
        String candlesTopic = p.get("candles-topic", "binance-candles") + suffix;
        String alertsTopic = p.get("alerts-topic", "binance-alerts") + suffix;
        String lateTopic = p.get("late-topic", "binance-late") + suffix;
        int parallelism = p.getInt("parallelism", 3);

        // Watermark: must allow at least the producer's --max-delay (5 s by default).
        long maxOutOfOrdernessMs = p.getLong("max-out-of-orderness-ms", 5_000);
        long idleTimeoutMs = p.getLong("idle-timeout-ms", 10_000);
        long windowMinutes = p.getLong("window-minutes", 1);

        double movePct = p.getDouble("move-pct", 0.5);
        long moveWindowMs = p.getLong("move-window-sec", 60) * 1000;
        long followUpMs = p.getLong("follow-up-sec", 300) * 1000;
        double whaleUsd = p.getDouble("whale-usd", 250_000);

        LOG.info("Starting: offset={} bounded={} parallelism={} watermark out-of-orderness={}ms "
                        + "input={} outputs={},{},{}",
                offset, bounded, parallelism, maxOutOfOrdernessMs, inputTopic, candlesTopic, alertsTopic, lateTopic);

        Map<String, Integer> topics = new LinkedHashMap<>();
        topics.put(inputTopic, 3);
        topics.put(candlesTopic, 1);
        topics.put(alertsTopic, 1);
        topics.put(lateTopic, 1);
        KafkaIO.ensureTopics(bootstrap, topics);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(parallelism);

        // ---- source + event time ------------------------------------------------------------
        WatermarkStrategy<Trade> watermarks = WatermarkStrategy
                .<Trade>forBoundedOutOfOrderness(Duration.ofMillis(maxOutOfOrdernessMs))
                .withTimestampAssigner((trade, kafkaTs) -> trade.ts);
        if (idleTimeoutMs > 0) {
            // A partition without data for this long stops holding the watermark back. With the
            // default key hashing one of the 3 partitions gets no symbol at all.
            watermarks = watermarks.withIdleness(Duration.ofMillis(idleTimeoutMs));
        }

        DataStream<Trade> trades = env
                .fromSource(KafkaIO.tradeSource(bootstrap, inputTopic, "binance-flink", offset, bounded),
                        watermarks, "binance-trades")
                .name("kafka: " + inputTopic);

        KeyedStream<Trade, String> bySymbol = trades.keyBy(t -> t.symbol);

        // ---- analytics module: 1-minute OHLCV candles per symbol ------------------------------
        OutputTag<Trade> lateTrades = new OutputTag<>("late-trades") {
        };
        SingleOutputStreamOperator<Candle> candles = bySymbol
                .window(TumblingEventTimeWindows.of(Duration.ofMinutes(windowMinutes)))
                .sideOutputLateData(lateTrades)
                .aggregate(new CandleAggregate(), new CandleWindowFunction())
                .name("candles " + windowMinutes + "m");

        candles.sinkTo(KafkaIO.jsonSink(bootstrap, candlesTopic, key((Candle c) -> c.symbol)))
                .name("kafka: " + candlesTopic);
        candles.getSideOutput(lateTrades)
                .sinkTo(KafkaIO.jsonSink(bootstrap, lateTopic, key((Trade t) -> t.symbol)))
                .name("kafka: " + lateTopic);

        // ---- event-driven module: alerts per symbol -------------------------------------------
        DataStream<Alert> alerts = bySymbol
                .process(new MarketAlertFunction(movePct, moveWindowMs, followUpMs, whaleUsd))
                .name("alerts");
        alerts.sinkTo(KafkaIO.jsonSink(bootstrap, alertsTopic, key((Alert a) -> a.symbol)))
                .name("kafka: " + alertsTopic);

        long started = System.currentTimeMillis();
        var result = env.execute("Binance trades (" + offset + (bounded ? ", bounded" : "") + ")");
        LOG.info("Job finished in {} ms (net runtime {} ms)",
                System.currentTimeMillis() - started, result.getNetRuntime());
    }

    private static <T> SerializationSchema<T> key(SymbolOf<T> symbolOf) {
        return element -> KafkaIO.utf8(symbolOf.symbol(element));
    }

    @FunctionalInterface
    private interface SymbolOf<T> extends java.io.Serializable {
        String symbol(T element);
    }

    static String usage() {
        return """
                Binance trades streaming job

                  --offset earliest|latest      where the Kafka source starts (default latest)
                  --bounded                     stop at the end of the data present at start-up
                  --bootstrap host:port         Kafka (default localhost:9092)
                  --parallelism N               default 3
                  --run-name NAME               output topics get a suffix, e.g. binance-candles-NAME
                  --max-out-of-orderness-ms N   watermark bound (default 5000, >= producer --max-delay)
                  --idle-timeout-ms N           partition idleness (default 10000, 0 = off)
                  --window-minutes N            candle window size (default 1)
                  --move-pct X                  PUMP/DUMP threshold in percent (default 0.5)
                  --move-window-sec N           PUMP/DUMP observation window (default 60)
                  --follow-up-sec N             follow-up timer after PUMP/DUMP (default 300)
                  --whale-usd X                 whale trade threshold in USDT (default 250000)
                """;
    }
}
