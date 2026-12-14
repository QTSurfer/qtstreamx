package com.qtsurfer.qtstreamx.exchange.bybit;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.qtsurfer.qtstreamx.core.client.StreamClient;
import com.qtsurfer.qtstreamx.core.client.StreamClientConfig;
import com.qtsurfer.qtstreamx.core.model.FundingRate;
import com.qtsurfer.qtstreamx.core.model.Instrument;
import com.qtsurfer.qtstreamx.core.model.Kline;
import com.qtsurfer.qtstreamx.core.model.Ticker;
import com.qtsurfer.qtstreamx.core.ws.WebSocketClient;
import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Bybit WebSocket v5 streaming client.
 *
 * <p>One client handles one category — spot or linear (USDⓈ-M perps). Inverse markets use the
 * same linear URL with different symbols but aren't enabled in the helper factories below.
 *
 * <p>Unlike Binance combined streams, Bybit subscribes after the WS is open: on connect we send
 * a single {@code {"op":"subscribe","args":[...]}} with every topic we collected during
 * {@code subscribeXxx} calls. Ping/pong keepalive is required every 20s on the v5 public
 * endpoints and IS sent, on {@link StreamClientConfig#pingInterval()} halved
 * drives it.
 *
 * <p>A topic registered once the socket is open is requested with a further {@code subscribe} op
 * instead of waiting for the next reconnection: coalesced for a short moment, in frames of at most
 * {@value #LIVE_CHUNK} topics and spaced so the connection stays well under the exchange's request
 * rate. A request that cannot be sent (socket closed) is dropped on purpose: the topic is already
 * in the registry and is sent with the next connection's initial subscribe.
 *
 * <p>Linear tickers carry both BBO + OHLC + funding rate in the same topic, so
 * {@link #subscribeTicker} and {@link #subscribeFundingRate} share one WS subscription under the
 * hood; the client dispatches both handlers from the same message.
 */
public class BybitStreamClient implements StreamClient {

    private static final Logger log = LoggerFactory.getLogger(BybitStreamClient.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final String SPOT_WS = "wss://stream.bybit.com/v5/public/spot";
    private static final String LINEAR_WS = "wss://stream.bybit.com/v5/public/linear";

    /** Linear perps only — interval comes from {@link BybitInstrumentsCache} per instrument. */
    private static final int DEFAULT_FUNDING_INTERVAL_HOURS = 8;

    public enum Category {
        SPOT,
        LINEAR
    }

    private final StreamClientConfig config;
    private final Category category;
    private volatile WebSocketClient wsClient;

    /** Topics per subscribe frame, for the initial subscribe and for live requests. */
    static final int LIVE_CHUNK = 10;
    private static final String LIVE_REQ_PREFIX = "live-";

    // Subscribe requests queued before connect.
    private final List<String> pendingTopics = new ArrayList<>();
    private final Object topicsLock = new Object();
    // Entries of pendingTopics already asked of the server (initial subscribe or live request);
    // -1 until connect() takes its snapshot.
    private int requestedTopicCount = -1;
    // True once the initial subscribe frames are out: live frames must not interleave with them.
    private boolean initialSent;
    // Live frames sent and not yet answered, by request id, to name the topics of a refused one.
    private final Map<String, List<String>> liveInFlight = new ConcurrentHashMap<>();
    private final Queue<String> liveQueue = new ConcurrentLinkedQueue<>();
    private final AtomicBoolean liveFlushRunning = new AtomicBoolean(false);
    private final AtomicLong requestId = new AtomicLong();
    private final Duration liveCoalesce;
    private final Duration liveFrameGap;
    /**
     * The subscribe frames sent on the current socket, as topic lists. Bybit rejects a WHOLE frame
     * when one of its topics is unknown and says nothing more: the other nine topics of the frame just
     * never stream. Linear answers {@code "error:handler not found,topic:tickers.X"}, spot answers
     * {@code "Invalid symbol :[tickers.X]"}; both name only the first one. Keeping the frames lets a
     * rejection be answered by re-sending the rest of that frame.
     */
    private final List<List<String>> sentFrames = new ArrayList<>();
    /** Topics Bybit refused on this socket and that are not being asked again right now. */
    private final Set<String> rejectedTopics = ConcurrentHashMap.newKeySet();
    private static final Pattern REJECTED_TOPIC =
            Pattern.compile("(?:topic:|Invalid symbol\\s*:\\s*\\[)([A-Za-z0-9._-]+)");
    /**
     * When a refused topic is asked again, each time alone in its own frame so that a new refusal costs
     * nothing else: a pair can be announced a moment before the socket knows it. After the last one the
     * topic waits for the next connection.
     */
    private List<Duration> rejectedRetryDelays = List.of(
            Duration.ofSeconds(5), Duration.ofSeconds(15), Duration.ofSeconds(45), Duration.ofMinutes(2),
            Duration.ofMinutes(5), Duration.ofMinutes(5), Duration.ofMinutes(5), Duration.ofMinutes(5));
    private final Map<String, Integer> rejectedRetries = new ConcurrentHashMap<>();
    private ScheduledExecutorService retryExec;
    private boolean closed;
    // Routing tables keyed by topic (e.g. "tickers.BTCUSDT", "kline.1.BTCUSDT").
    private final Map<String, Subscription<Ticker>> tickerSubs = new ConcurrentHashMap<>();
    private final Map<String, FundingSubscription> fundingSubs = new ConcurrentHashMap<>();
    private final Map<String, Subscription<Kline>> klineSubs = new ConcurrentHashMap<>();
    // Last-seen funding fields per topic. Bybit v5 linear tickers snapshots carry fundingRate +
    // nextFundingTime; subsequent deltas only include fields that changed. Without caching,
    // adaptFundingRate returns null for 99.99% of deltas and downstream sees only ~1 frate
    // emission per reconnect. We cache and emit on every tickers delta using the last known
    // rate/nextFundingTime + the current markPrice/ts.
    private final Map<String, FundingCache> fundingCache = new ConcurrentHashMap<>();

    private volatile Runnable disconnectHandler = () -> {};
    private final AtomicBoolean disconnectFired = new AtomicBoolean(false);

    // Funding REST re-seed. Bybit linear funding lives ONLY in the tickers SNAPSHOT (deltas omit it);
    // if the WS reader stalls during the snapshot burst (e.g. backpressure from a downstream consumer
    // under a high-rate sibling feed) the snapshot is missed and cache.rate stays null forever, so
    // that perp never emits funding while its ticker keeps flowing off deltas — leaving roughly half
    // the perpetual universe without funding. Seeding cache.rate from the REST tickers endpoint on
    // connect + every 5 min makes funding independent of catching the fragile one-shot snapshot.
    private static final String LINEAR_TICKERS_REST =
            "https://api.bybit.com/v5/market/tickers?category=linear";
    private static final long FUNDING_RESEED_PERIOD_S = 300L; // 5 min
    private final HttpClient http =
            HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    private final Supplier<String> linearTickersFetcher;
    private ScheduledExecutorService fundingReseedExec;

    /**
     * Keepalive ping. Bybit v5 public endpoints close an idle socket after 20s, and this client
     * documented that requirement since it was written without ever implementing it — the javadoc
     * called the executor "optional". The connection therefore survived only while inbound traffic
     * happened to keep it warm, and any link whose instruments went quiet for 20s was closed with
     * 1006 and reconnected.
     *
     * <p>Measured on ingS3, 2026-08-01: bybit-linear reported drops=1676 and reconnects=1676 — the
     * SAME number, because every "drop" was the gap of a reconnect, not a buffer overflow. Roughly
     * one a minute per replica. bybit-spot on the same process showed 16, which is what ruled out
     * the host: same machine, same CPU, same NIC (0 errors in 1.75e9 packets), different topic mix.
     * Raising CPU headroom changed the rate by nothing at all.
     */
    private ScheduledExecutorService pingExec;

    private ScheduledFuture<?> pingTask;
    private ScheduledFuture<?> fundingReseedTask;

    /**
     * At most one funding record per instrument per exchange-second (see {@link #buildFundingRate}).
     * Bybit pushes a linear tickers delta up to every 100 ms and every delta used to become a funding
     * record carrying the last known rate: on 2026-11-27 15:00Z 99.45 % of 207 421 records in a minute
     * repeated the previous one of the same instrument (3 457 per second over 907 instruments), enough
     * to overflow the ingest queue of the {@code bybit} stream on a 4-core node. Binance already
     * delivers one funding record per second per instrument. {@code 0} turns the limit off.
     */
    static final long DEFAULT_FUNDING_MIN_INTERVAL_MS = 1000;
    /** Environment variable that overrides the interval in milliseconds ({@code 0} = every delta). */
    static final String FUNDING_MIN_INTERVAL_ENV = "QTSTREAMX_BYBIT_FUNDING_MIN_INTERVAL_MS";
    private final long fundingMinIntervalMs;

    /** The configured interval: the default when the value is absent, not a number, or negative. */
    static long resolveFundingMinIntervalMs(String raw) {
        if (raw == null || raw.isBlank()) return DEFAULT_FUNDING_MIN_INTERVAL_MS;
        try {
            long v = Long.parseLong(raw.trim());
            return v >= 0 ? v : DEFAULT_FUNDING_MIN_INTERVAL_MS;
        } catch (NumberFormatException e) {
            return DEFAULT_FUNDING_MIN_INTERVAL_MS;
        }
    }

    public BybitStreamClient(StreamClientConfig config, Category category) {
        this(config, category, null);
    }

    /** Test seam: inject the raw {@code /v5/market/tickers?category=linear} JSON body fetcher (null =
     *  the real HTTP GET) to exercise the funding REST re-seed without network. */
    BybitStreamClient(
            StreamClientConfig config, Category category, Supplier<String> linearTickersFetcher) {
        this(config, category, linearTickersFetcher, Duration.ofMillis(200), Duration.ofMillis(250));
    }

    /** Test seam: also the coalescing delay and the spacing between live frames. */
    BybitStreamClient(
            StreamClientConfig config,
            Category category,
            Supplier<String> linearTickersFetcher,
            Duration liveCoalesce,
            Duration liveFrameGap) {
        this(config, category, linearTickersFetcher, liveCoalesce, liveFrameGap,
                resolveFundingMinIntervalMs(System.getenv(FUNDING_MIN_INTERVAL_ENV)));
    }

    /** Test seam: also the minimum interval between two funding records of one instrument. */
    BybitStreamClient(
            StreamClientConfig config,
            Category category,
            Supplier<String> linearTickersFetcher,
            Duration liveCoalesce,
            Duration liveFrameGap,
            long fundingMinIntervalMs) {
        this.fundingMinIntervalMs = fundingMinIntervalMs;
        this.config = config;
        this.category = category;
        this.linearTickersFetcher =
                linearTickersFetcher != null ? linearTickersFetcher : this::httpGetLinearTickers;
        this.liveCoalesce = liveCoalesce;
        this.liveFrameGap = liveFrameGap;
    }

    /** Test seam: live frames sent and not yet answered. */
    int liveInFlightSize() {
        return liveInFlight.size();
    }

    public static BybitStreamClient spot(StreamClientConfig config) {
        return new BybitStreamClient(config, Category.SPOT);
    }

    public static BybitStreamClient linear(StreamClientConfig config) {
        return new BybitStreamClient(config, Category.LINEAR);
    }

    @Override
    public void connect() throws Exception {
        List<String> initial;
        synchronized (topicsLock) {
            if (pendingTopics.isEmpty()) {
                throw new IllegalStateException("No subscriptions registered. Subscribe before connecting.");
            }
            initial = new ArrayList<>(pendingTopics);
            requestedTopicCount = initial.size();
            // ids of the previous socket never get a reply
            liveInFlight.clear();
            initialSent = false;
        }
        wsClient = config.wsClientFactory().get();
        disconnectFired.set(false);
        wsClient.onMessage(this::handleMessage);
        wsClient.onClose((code, reason) -> {
            log.warn("Bybit WS closed: {} {}", code, reason);
            fireDisconnect();
        });
        wsClient.onError(err -> {
            log.error("Bybit WS error: {}", err.getMessage());
            fireDisconnect();
        });

        String url = category == Category.SPOT ? SPOT_WS : LINEAR_WS;
        log.info("Connecting to Bybit {} with {} topics", category, initial.size());
        wsClient.connect(url);

        // Subscribe op sends all topics in one frame. Bybit caps each frame at 21k bytes and 10
        // topics per subscribe on some endpoints; our typical pool stays well below that, but
        // split into chunks of 10 defensively — the WS accepts multiple subscribe frames.
        synchronized (sentFrames) {
            sentFrames.clear();
            // a new socket is asked for everything again, with its own retries
            rejectedTopics.clear();
            rejectedRetries.clear();
            for (int i = 0; i < initial.size(); i += LIVE_CHUNK) {
                List<String> chunk = List.copyOf(initial.subList(i, Math.min(i + LIVE_CHUNK, initial.size())));
                sentFrames.add(chunk);
                wsClient.send("{\"op\":\"subscribe\",\"args\":" + toJsonArray(chunk) + "}");
            }
        }

        // Topics registered while the handshake and the initial frames were running are in
        // neither: request them now, and let live requests go out from here on.
        List<String> late;
        synchronized (topicsLock) {
            late = new ArrayList<>(pendingTopics.subList(requestedTopicCount, pendingTopics.size()));
            requestedTopicCount = pendingTopics.size();
            initialSent = true;
        }
        late.forEach(this::enqueueLive);

        schedulePing();
        scheduleFundingReseed();
    }

    /**
     * Send {@code {"op":"ping"}} on a fixed schedule.
     *
     * <p>Interval is {@link StreamClientConfig#pingInterval()}, which already defaults to 20s — the
     * value was sitting there unused. It is halved here: pinging AT the timeout leaves no room for
     * one lost frame or a slow round trip from a distant region, and the node that surfaced this
     * runs in Tokyo. Floor of 5s mirrors the HTX and Bitget clients, which have always done this.
     */
    private synchronized void schedulePing() {
        long intervalSec = Math.max(5L, config.pingInterval().getSeconds() / 2);
        if (pingExec == null) {
            pingExec = Executors.newSingleThreadScheduledExecutor(
                    r -> {
                        Thread t = new Thread(r, "bybit-ping-" + category);
                        t.setDaemon(true);
                        return t;
                    });
        }
        if (pingTask != null) {
            pingTask.cancel(false);
        }
        pingTask = pingExec.scheduleAtFixedRate(
                () -> {
                    try {
                        wsClient.send("{\"op\":\"ping\"}");
                    } catch (Exception e) {
                        // Never let a failed ping kill the scheduler: the socket is closing anyway
                        // and onClose already drives the reconnect.
                        log.debug("Bybit ping failed ({}): {}", category, e.getMessage());
                    }
                },
                intervalSec, intervalSec, java.util.concurrent.TimeUnit.SECONDS);
        log.info("Bybit {} keepalive ping every {}s", category, intervalSec);
    }

    @Override
    public void onDisconnect(Runnable handler) {
        this.disconnectHandler = handler;
    }

    private void fireDisconnect() {
        if (disconnectFired.compareAndSet(false, true)) {
            try {
                disconnectHandler.run();
            } catch (RuntimeException e) {
                log.error("disconnect handler threw: {}", e.getMessage(), e);
            }
        }
    }

    /**
     * Subscribe to the {@code tickers.<symbol>} topic. On the linear stream this topic carries
     * bid/ask + OHLC + funding rate; the handler only sees the ticker fields. Pair with
     * {@link #subscribeFundingRate} on the same instrument to extract funding — both handlers
     * are driven by the same incoming message.
     */
    @Override
    public void subscribeTicker(Instrument instrument, Consumer<Ticker> handler) {
        String topic = "tickers." + BybitSymbols.toStream(instrument);
        addTopicOnce(topic);
        tickerSubs.put(topic, new Subscription<>(instrument, handler));
    }

    /**
     * Subscribe to kline updates. Bybit intervals are numeric minutes (e.g. {@code "1"},
     * {@code "5"}, {@code "60"}) or {@code "D"}, {@code "W"}, {@code "M"} — notably no
     * 1-second equivalent. Callers with {@code "1s"} should map to {@code "1"} and accept the
     * coarser cadence.
     */
    @Override
    public void subscribeKline(Instrument instrument, String interval, Consumer<Kline> handler) {
        // Bybit intervals are numeric minutes or D/W/M — no "1s" / "1m" etc. Callers shaped
        // around the Binance convention ("1s", "1m", "5m", …) get re-mapped here so the
        // subscribe op doesn't receive an invalid topic. An invalid topic in a mixed-chunk
        // subscribe frame causes Bybit to reject the whole chunk → WS idles → 20 s timeout
        // → 1006 abnormal closure on the link. 2026-04-24.
        String bybitInterval = remapKlineInterval(interval);
        String topic = "kline." + bybitInterval + "." + BybitSymbols.toStream(instrument);
        addTopicOnce(topic);
        klineSubs.put(topic, new Subscription<>(instrument, handler));
    }

    private static final AtomicBoolean warnedOneSecondMapped = new AtomicBoolean(false);

    private static String remapKlineInterval(String interval) {
        if (interval == null) throw new IllegalArgumentException("Bybit kline interval is null");
        switch (interval) {
            case "1s":
                // Bybit spot klines are minute-granular; upstream callers shaped around the
                // Binance "1s" convention get the coarsest Bybit bucket (1-minute). Log at WARN
                // once per client instance so it's visible on startup without flooding the log
                // with one line per instrument.
                if (warnedOneSecondMapped.compareAndSet(false, true)) {
                    log.warn("Bybit has no 1-second klines — mapping '1s' → '1' (1-minute) for all subscribes");
                }
                return "1";
            case "1m": return "1";
            case "3m": return "3";
            case "5m": return "5";
            case "15m": return "15";
            case "30m": return "30";
            case "1h": return "60";
            case "2h": return "120";
            case "4h": return "240";
            case "6h": return "360";
            case "12h": return "720";
            case "1d": return "D";
            case "1w": return "W";
            case "1M": return "M";
            default:
                return interval; // assume caller passed a native Bybit value like "1" or "D"
        }
    }

    /**
     * Subscribe to funding rate updates derived from the linear {@code tickers.<symbol>} topic.
     * Rejected on spot because funding rates don't exist there.
     *
     * <p>If {@link #subscribeTicker} is also called for this instrument, both handlers fire on
     * every incoming linear-ticker message — the same topic under the hood.
     */
    @Override
    public void subscribeFundingRate(Instrument instrument, Consumer<FundingRate> handler) {
        if (category != Category.LINEAR) {
            throw new UnsupportedOperationException(
                    "Funding rates only available on Bybit linear streams");
        }
        subscribeFundingRate(instrument, DEFAULT_FUNDING_INTERVAL_HOURS, handler);
    }

    /**
     * Same as {@link #subscribeFundingRate(Instrument, Consumer)} but with an explicit funding
     * interval for pairs that settle at a non-default cadence (e.g. BTCUSDT settles every 4h).
     * The interval is passed through to the {@link FundingRate#intervalHours} field so downstream
     * scaling (r1/r8 in the NATS bridge) works correctly.
     */
    public void subscribeFundingRate(
            Instrument instrument, int intervalHours, Consumer<FundingRate> handler) {
        if (category != Category.LINEAR) {
            throw new UnsupportedOperationException(
                    "Funding rates only available on Bybit linear streams");
        }
        String topic = "tickers." + BybitSymbols.toStream(instrument);
        addTopicOnce(topic);
        fundingSubs.put(topic, new FundingSubscription(instrument, handler, intervalHours));
    }

    @Override
    public boolean isConnected() {
        return wsClient != null && wsClient.isOpen();
    }

    @Override
    public void close() throws Exception {
        if (fundingReseedTask != null) {
            fundingReseedTask.cancel(false);
        }
        if (fundingReseedExec != null) {
            fundingReseedExec.shutdownNow();
        }
        if (pingTask != null) {
            pingTask.cancel(false);
        }
        if (pingExec != null) {
            pingExec.shutdownNow();
        }
        dropQueued();
        stopRetries();
        if (wsClient != null) {
            wsClient.close();
        }
    }

    void handleMessage(String message) { // package-private: tests feed canned frames
        try {
            JsonNode root = MAPPER.readTree(message);
            // Subscribe ack / pong responses arrive with {"success":true, "op":"subscribe"/"pong"}
            // and no topic. The answer to a live subscribe is checked first. A FAILED subscribe ack, live
            // or initial, is the only sign that a whole frame is dead, so it is handled, not skipped.
            if (!root.has("topic")) {
                if (root.has("req_id")) handleLiveReply(root);
                if ("subscribe".equals(root.path("op").asText("")) && !root.path("success").asBoolean(true)) {
                    onSubscribeRejected(root.path("ret_msg").asText(""));
                }
                return;
            }

            String topic = root.get("topic").asText();
            long tsMs = root.path("ts").asLong(0L);
            JsonNode data = root.path("data");
            if (data.isMissingNode()) return;

            Subscription<Ticker> tsub = tickerSubs.get(topic);
            FundingSubscription fsub = fundingSubs.get(topic);
            if (tsub != null || fsub != null) {
                // Tickers arrive as an object; linear perps include bid/ask + funding, spot does
                // not. The same payload feeds both ticker and funding subscribers when wired.
                Ticker ticker = category == Category.LINEAR
                        ? BybitAdapters.adaptTickerLinear(
                                tsub != null ? tsub.instrument() : fsub.instrument(), data, tsMs)
                        : BybitAdapters.adaptTickerSpot(tsub.instrument(), data, tsMs);
                if (tsub != null) tsub.handler().accept(ticker);
                if (fsub != null) {
                    FundingRate fr = buildFundingRate(topic, fsub, data, tsMs);
                    if (fr != null) fsub.handler().accept(fr);
                }
                return;
            }

            Subscription<Kline> ksub = klineSubs.get(topic);
            if (ksub != null && data.isArray()) {
                for (JsonNode entry : data) {
                    ksub.handler().accept(BybitAdapters.adaptKline(ksub.instrument(), entry));
                }
            }
        } catch (Exception e) {
            log.error("Failed to parse Bybit message: {}", e.getMessage());
        }
    }

    /**
     * Emit a {@link FundingRate} using the latest-known funding fields for the topic. Bybit
     * deltas usually omit {@code fundingRate} and {@code nextFundingTime}; we cache whatever
     * the snapshot (or occasional delta) carries and replay those values on each subsequent
     * ticker update, refreshing {@code markPrice} + timestamp each time. Returns null only
     * until the first snapshot has arrived with a real fundingRate.
     */
    private FundingRate buildFundingRate(String topic, FundingSubscription fsub, JsonNode data, long tsMs) {
        FundingCache cache = fundingCache.computeIfAbsent(topic, k -> new FundingCache());
        java.math.BigDecimal rateFromMsg = BybitAdapters.optDecimal(data, "fundingRate");
        if (rateFromMsg != null) cache.rate = rateFromMsg;
        long nextFromMsg = BybitAdapters.optLong(data, "nextFundingTime");
        if (nextFromMsg > 0) cache.nextFundingMs = nextFromMsg;
        java.math.BigDecimal markFromMsg = BybitAdapters.optDecimal(data, "markPrice");
        if (markFromMsg != null) cache.markPrice = markFromMsg;
        if (cache.rate == null) return null;
        if (fundingMinIntervalMs > 0) {
            // One record per instrument per interval, bucketed on the EXCHANGE timestamp, not on this
            // machine's clock: the two replicas of a node and the three nodes all receive the same
            // deltas, keep the same first one of each bucket, and so still produce identical records
            // (same subject and timestamp) for the union of sources to deduplicate. A change of the
            // rate or of the next funding time always passes, because it is the only thing that
            // carries information; the mark price alone does not count (it moves on every delta and
            // is not stored).
            long ts = tsMs > 0 ? tsMs : System.currentTimeMillis();
            long bucket = Math.floorDiv(ts, fundingMinIntervalMs);
            java.math.BigDecimal last = cache.lastEmitRate;
            boolean changed = last == null || cache.rate.compareTo(last) != 0
                    || cache.nextFundingMs != cache.lastEmitNextMs;
            if (!changed && bucket == cache.lastEmitBucket) return null;
            cache.lastEmitBucket = bucket;
            cache.lastEmitRate = cache.rate;
            cache.lastEmitNextMs = cache.nextFundingMs;
        }
        return new FundingRate(
                fsub.instrument(),
                cache.rate,
                cache.markPrice,
                cache.nextFundingMs * 1_000L,
                fsub.intervalHours(),
                tsMs * 1_000L);
    }

    /** LINEAR only: (re)start the periodic REST funding re-seed — a first run a few seconds after
     *  connect, then every {@link #FUNDING_RESEED_PERIOD_S}s. connect() can be called again on
     *  reconnect, so cancel any prior schedule first. */
    private synchronized void scheduleFundingReseed() {
        if (category != Category.LINEAR || fundingSubs.isEmpty()) {
            return;
        }
        if (fundingReseedExec == null) {
            fundingReseedExec =
                    Executors.newSingleThreadScheduledExecutor(
                            r -> {
                                Thread t = new Thread(r, "bybit-funding-reseed");
                                t.setDaemon(true);
                                return t;
                            });
        }
        if (fundingReseedTask != null) {
            fundingReseedTask.cancel(false);
        }
        fundingReseedTask =
                fundingReseedExec.scheduleWithFixedDelay(
                        this::reseedFundingFromRest, 3, FUNDING_RESEED_PERIOD_S, TimeUnit.SECONDS);
    }

    /**
     * Seed {@link FundingCache#rate} (+ nextFundingTime / markPrice) for every subscribed linear topic
     * from the REST tickers endpoint, so a perp whose WS funding SNAPSHOT was missed still emits
     * funding on its next ticker delta instead of staying dark. Best-effort: a failed fetch leaves the
     * cache as-is until the next run. Package-private for tests.
     */
    void reseedFundingFromRest() {
        try {
            JsonNode list = MAPPER.readTree(linearTickersFetcher.get()).path("result").path("list");
            int seeded = 0;
            for (JsonNode t : list) {
                String topic = "tickers." + t.path("symbol").asText();
                if (!fundingSubs.containsKey(topic)) {
                    continue;
                }
                BigDecimal rate = BybitAdapters.optDecimal(t, "fundingRate");
                if (rate == null) {
                    continue;
                }
                FundingCache cache = fundingCache.computeIfAbsent(topic, k -> new FundingCache());
                cache.rate = rate;
                long next = BybitAdapters.optLong(t, "nextFundingTime");
                if (next > 0) {
                    cache.nextFundingMs = next;
                }
                BigDecimal mark = BybitAdapters.optDecimal(t, "markPrice");
                if (mark != null) {
                    cache.markPrice = mark;
                }
                seeded++;
            }
            log.info(
                    "Bybit linear funding REST-reseed: seeded {} of {} subscribed topics",
                    seeded,
                    fundingSubs.size());
        } catch (Exception e) {
            log.warn("Bybit funding REST-reseed failed: {}", e.getMessage());
        }
    }

    private String httpGetLinearTickers() {
        try {
            HttpRequest req =
                    HttpRequest.newBuilder(URI.create(LINEAR_TICKERS_REST))
                            .timeout(Duration.ofSeconds(15))
                            .GET()
                            .build();
            HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() != 200) {
                throw new IllegalStateException("HTTP " + resp.statusCode());
            }
            return resp.body();
        } catch (Exception e) {
            throw new RuntimeException(
                    "bybit linear tickers REST fetch failed: " + e.getMessage(), e);
        }
    }

    /**
     * Bybit refused a subscribe frame. Log it, drop the topics it named, and re-send the rest of
     * every frame that carried one of them, so one unknown symbol (a delisting, a naming change)
     * costs that symbol and not the nine others sharing its frame. If the refusal names no topic we
     * can match, all we can do is say so.
     */
    void onSubscribeRejected(String retMsg) { // package-private: tests drive it via handleMessage
        List<String> named = new ArrayList<>();
        Matcher m = REJECTED_TOPIC.matcher(retMsg);
        while (m.find()) named.add(m.group(1));
        if (named.isEmpty()) {
            log.warn("Bybit {} subscribe REJECTED and no topic named: {} (frame not re-sent)", category, retMsg);
            return;
        }
        rejectedTopics.addAll(named);
        List<String> refused = new ArrayList<>();
        int resent = 0;
        WebSocketClient ws = wsClient;
        synchronized (sentFrames) {
            List<List<String>> affected = new ArrayList<>();
            for (List<String> frame : sentFrames) {
                for (String t : named) {
                    if (frame.contains(t)) { affected.add(frame); break; }
                }
            }
            for (List<String> frame : affected) {
                named.stream().filter(frame::contains).forEach(refused::add);
                sentFrames.remove(frame);
                List<String> rest = frame.stream().filter(t -> !rejectedTopics.contains(t)).toList();
                if (rest.isEmpty() || ws == null) continue;
                sentFrames.add(rest);
                ws.send("{\"op\":\"subscribe\",\"args\":" + toJsonArray(rest) + "}");
                resent += rest.size();
            }
        }
        log.warn("Bybit {} subscribe REJECTED for {} ({}); re-subscribed the other {} topics of the frame",
                category, named, retMsg, resent);
        refused.forEach(this::scheduleRetry);
    }

    private synchronized void scheduleRetry(String topic) {
        if (closed) return;
        int attempt = rejectedRetries.merge(topic, 1, Integer::sum);
        if (attempt > rejectedRetryDelays.size()) {
            if (attempt == rejectedRetryDelays.size() + 1) {
                log.warn("Bybit {} {} still refused after {} retries; it waits for the next connection",
                        category, topic, rejectedRetryDelays.size());
            }
            return;
        }
        if (retryExec == null) {
            retryExec = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "bybit-" + category.name().toLowerCase() + "-retry");
                t.setDaemon(true);
                return t;
            });
        }
        retryExec.schedule(() -> retryRejected(topic),
                rejectedRetryDelays.get(attempt - 1).toMillis(), TimeUnit.MILLISECONDS);
    }

    /** Ask a refused topic again, alone. A socket that is gone needs nothing: the next one asks for it. */
    private void retryRejected(String topic) {
        WebSocketClient ws = wsClient;
        if (ws == null || !ws.isOpen()) return;
        try {
            synchronized (sentFrames) {
                if (!rejectedTopics.remove(topic)) return;
                sentFrames.add(List.of(topic));
                ws.send("{\"op\":\"subscribe\",\"args\":" + toJsonArray(List.of(topic)) + "}");
            }
            log.info("Bybit {} asking again for refused topic {}", category, topic);
        } catch (RuntimeException e) {
            log.warn("Bybit {} could not ask again for {}: {}", category, topic, e.getMessage());
        }
    }

    private synchronized void stopRetries() {
        closed = true;
        if (retryExec != null) {
            retryExec.shutdownNow();
        }
    }

    /** Test seam: the waits between retries of a refused topic. */
    void rejectedRetryDelays(List<Duration> delays) {
        this.rejectedRetryDelays = List.copyOf(delays);
    }

    /** Remember a frame sent on the current socket, so that a refusal naming one of its topics can re-send the rest. */
    private void recordFrame(List<String> topics) {
        synchronized (sentFrames) {
            sentFrames.add(List.copyOf(topics));
        }
    }

    /** Topics refused by Bybit on this socket (test seam). */
    Set<String> rejectedTopics() {
        return Collections.unmodifiableSet(rejectedTopics);
    }

    private void addTopicOnce(String topic) {
        boolean live = false;
        synchronized (topicsLock) {
            // The registry is what makes a topic idempotent: one already in it was either sent with
            // the initial subscribe or requested live, and is never requested again.
            if (pendingTopics.contains(topic)) {
                return;
            }
            pendingTopics.add(topic);
            if (initialSent && requestedTopicCount >= 0 && isConnected()) {
                requestedTopicCount = pendingTopics.size();
                live = true;
            }
        }
        if (live) {
            enqueueLive(topic);
        }
    }

    private void enqueueLive(String topic) {
        liveQueue.add(topic);
        if (liveFlushRunning.compareAndSet(false, true)) {
            Thread.ofVirtual().name("bybit-live-subscribe").start(this::flushLive);
        }
    }

    /**
     * Drains the live queue into subscribe frames. A single runner at a time, so frames are never
     * sent concurrently with each other and never faster than one per {@code liveFrameGap}.
     */
    private void flushLive() {
        try {
            sleep(liveCoalesce);
            while (true) {
                List<String> chunk = new ArrayList<>(LIVE_CHUNK);
                String next;
                while (chunk.size() < LIVE_CHUNK && (next = liveQueue.poll()) != null) {
                    chunk.add(next);
                }
                if (chunk.isEmpty()) {
                    break;
                }
                WebSocketClient ws = wsClient;
                if (ws == null || !ws.isOpen()) {
                    log.info("Bybit live subscribe dropped for {} topics: socket closed; they join the next connection",
                            chunk.size() + liveQueue.size());
                    dropQueued();
                    break;
                }
                String reqId = LIVE_REQ_PREFIX + requestId.incrementAndGet();
                liveInFlight.put(reqId, chunk);
                recordFrame(chunk);
                try {
                    ws.send(liveFrame(chunk, reqId));
                } catch (RuntimeException e) {
                    liveInFlight.remove(reqId);
                    throw e;
                }
                log.info("Bybit live subscribe req_id={} topics={}", reqId, chunk.size());
                if (!liveQueue.isEmpty()) {
                    sleep(liveFrameGap);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            dropQueued();
        } catch (RuntimeException e) {
            log.warn("Bybit live subscribe failed: {}; the topics join the next connection", e.getMessage());
            dropQueued();
        } finally {
            liveFlushRunning.set(false);
            // A topic queued just as the runner was finishing would otherwise wait for the next
            // registration or reconnection; this re-check closes that window of a few
            // microseconds. It cannot be exercised deterministically, so it has no test of its own.
            if (!liveQueue.isEmpty() && liveFlushRunning.compareAndSet(false, true)) {
                Thread.ofVirtual().name("bybit-live-subscribe").start(this::flushLive);
            }
        }
    }

    /** Forgets the requests still waiting: the topics stay in the registry and join the next connection. */
    private void dropQueued() {
        liveQueue.clear();
    }

    private static void sleep(Duration d) throws InterruptedException {
        if (!d.isZero()) {
            Thread.sleep(d);
        }
    }

    static String liveFrame(List<String> topics, String reqId) {
        var root = MAPPER.createObjectNode();
        root.put("req_id", reqId);
        root.put("op", "subscribe");
        var args = root.putArray("args");
        topics.forEach(args::add);
        return root.toString();
    }

    /**
     * The answer to a live subscribe: {@code "success":true} when accepted, {@code "success":false}
     * with a {@code ret_msg} when refused. A refused topic is only logged: it stays in the registry
     * and is sent with the next connection's initial subscribe. Replies to the initial subscribe
     * carry no live request id and are left alone, as before.
     */
    private void handleLiveReply(JsonNode root) {
        String reqId = root.path("req_id").asText("");
        if (!reqId.startsWith(LIVE_REQ_PREFIX)) {
            return;
        }
        List<String> topics = liveInFlight.remove(reqId);
        if (!root.path("success").asBoolean(false)) {
            log.warn("Bybit refused live subscribe req_id={} topics={}: {}", reqId,
                    topics == null ? "?" : topics.size() + " " + topics, root.path("ret_msg").asText(""));
        }
    }

    private static String toJsonArray(List<String> items) {
        StringBuilder sb = new StringBuilder(items.size() * 32);
        sb.append('[');
        for (int i = 0; i < items.size(); i++) {
            if (i > 0) sb.append(',');
            sb.append('"').append(items.get(i)).append('"');
        }
        sb.append(']');
        return sb.toString();
    }

    /** Package-private exposure for tests that inspect queued topics. */
    List<String> pendingTopics() {
        return Collections.unmodifiableList(pendingTopics);
    }

    private record Subscription<T>(Instrument instrument, Consumer<T> handler) {}

    private record FundingSubscription(
            Instrument instrument, Consumer<FundingRate> handler, int intervalHours) {}

    private static final class FundingCache {
        volatile BigDecimal rate;
        volatile BigDecimal markPrice;
        volatile long nextFundingMs;
        // what the last emitted record carried and the bucket it was emitted in (the funding cap)
        volatile BigDecimal lastEmitRate;
        volatile long lastEmitNextMs;
        volatile long lastEmitBucket = Long.MIN_VALUE;
    }
}
