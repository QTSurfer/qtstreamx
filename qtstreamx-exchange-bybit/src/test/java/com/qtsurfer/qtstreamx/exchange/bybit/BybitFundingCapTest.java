package com.qtsurfer.qtstreamx.exchange.bybit;

import static org.assertj.core.api.Assertions.assertThat;

import com.qtsurfer.qtstreamx.core.client.StreamClientConfig;
import com.qtsurfer.qtstreamx.core.model.FundingRate;
import com.qtsurfer.qtstreamx.core.model.Instrument;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Bybit pushes a linear tickers delta up to every 100 ms and the client used to turn each one into a
 * funding record carrying the last known rate, 98 to 99.5 % of them identical to the previous record of
 * the same instrument. The client now emits at most one record per instrument per exchange-second, and
 * always lets a real change (rate or next funding time) through.
 */
class BybitFundingCapTest {

    private static final Instrument ETH = new Instrument("ETH", "USDT", "USDT");
    private static final Instrument BTC = new Instrument("BTC", "USDT", "USDT");
    private static final long T0 = 1_781_716_915_000L; // a whole exchange second, in ms

    private static String snapshot(String sym, long ts, String rate, long next) {
        return "{\"topic\":\"tickers." + sym + "\",\"ts\":" + ts + ",\"data\":{\"symbol\":\"" + sym
                + "\",\"fundingRate\":\"" + rate + "\",\"nextFundingTime\":\"" + next + "\",\"markPrice\":\"100\"}}";
    }

    /** A bare delta: only the mark price moved, exactly what Bybit sends between changes. */
    private static String delta(String sym, long ts, String mark) {
        return "{\"topic\":\"tickers." + sym + "\",\"ts\":" + ts + ",\"data\":{\"symbol\":\"" + sym
                + "\",\"markPrice\":\"" + mark + "\"}}";
    }

    private static String rateOnly(String sym, long ts, String rate) {
        return "{\"topic\":\"tickers." + sym + "\",\"ts\":" + ts + ",\"data\":{\"symbol\":\"" + sym
                + "\",\"fundingRate\":\"" + rate + "\"}}";
    }

    private static BybitStreamClient client(long minIntervalMs) {
        return new BybitStreamClient(
                StreamClientConfig.withDefaults(() -> null),
                BybitStreamClient.Category.LINEAR,
                null,
                Duration.ZERO,
                Duration.ZERO,
                minIntervalMs);
    }

    private static List<FundingRate> collect(BybitStreamClient c, Instrument... ins) {
        List<FundingRate> out = new ArrayList<>();
        for (Instrument i : ins) c.subscribeFundingRate(i, out::add);
        return out;
    }

    @Test
    void tenDeltasInOneExchangeSecondGiveOneRecord() {
        BybitStreamClient c = client(1000);
        List<FundingRate> out = collect(c, ETH);
        c.handleMessage(snapshot("ETHUSDT", T0, "0.0001", 1_781_740_800_000L));
        for (int i = 1; i < 10; i++) c.handleMessage(delta("ETHUSDT", T0 + i * 100L, "2500." + i));

        assertThat(out).hasSize(1);
        assertThat(out.get(0).timestamp()).isEqualTo(T0 * 1_000L);
    }

    @Test
    void oneRecordPerSecondWhenDeltasKeepComing() {
        BybitStreamClient c = client(1000);
        List<FundingRate> out = collect(c, ETH);
        c.handleMessage(snapshot("ETHUSDT", T0, "0.0001", 1_781_740_800_000L));
        for (int sec = 0; sec < 5; sec++) {
            for (int i = 0; i < 10; i++) c.handleMessage(delta("ETHUSDT", T0 + sec * 1000L + i * 100L, "2500"));
        }

        assertThat(out).hasSize(5); // seconds 0..4, the first delta of each (the snapshot is second 0's)
        assertThat(out).extracting(FundingRate::timestamp)
                .containsExactly(T0 * 1_000L, (T0 + 1000) * 1_000L, (T0 + 2000) * 1_000L,
                        (T0 + 3000) * 1_000L, (T0 + 4000) * 1_000L);
    }

    @Test
    void aChangeOfTheRateInTheSameSecondStillGoesOut() {
        BybitStreamClient c = client(1000);
        List<FundingRate> out = collect(c, ETH);
        c.handleMessage(snapshot("ETHUSDT", T0, "0.0001", 1_781_740_800_000L));
        c.handleMessage(delta("ETHUSDT", T0 + 100, "2501"));
        c.handleMessage(rateOnly("ETHUSDT", T0 + 200, "0.0002"));
        c.handleMessage(delta("ETHUSDT", T0 + 300, "2502"));

        assertThat(out).hasSize(2);
        assertThat(out.get(1).rate()).isEqualByComparingTo("0.0002");
    }

    @Test
    void aChangeOfTheNextFundingTimeAlsoGoesOut() {
        BybitStreamClient c = client(1000);
        List<FundingRate> out = collect(c, ETH);
        c.handleMessage(snapshot("ETHUSDT", T0, "0.0001", 1_781_740_800_000L));
        c.handleMessage(snapshot("ETHUSDT", T0 + 100, "0.0001", 1_781_769_600_000L));

        assertThat(out).hasSize(2);
        assertThat(out.get(1).nextFundingTime()).isEqualTo(1_781_769_600_000L * 1_000L);
    }

    @Test
    void theMarkPriceAloneIsNotAChange() {
        BybitStreamClient c = client(1000);
        List<FundingRate> out = collect(c, ETH);
        c.handleMessage(snapshot("ETHUSDT", T0, "0.0001", 1_781_740_800_000L));
        c.handleMessage(delta("ETHUSDT", T0 + 100, "9999"));
        c.handleMessage(delta("ETHUSDT", T0 + 200, "1"));

        assertThat(out).hasSize(1);
    }

    @Test
    void instrumentsAreLimitedIndependently() {
        BybitStreamClient c = client(1000);
        List<FundingRate> out = collect(c, ETH, BTC);
        c.handleMessage(snapshot("ETHUSDT", T0, "0.0001", 1_781_740_800_000L));
        c.handleMessage(snapshot("BTCUSDT", T0 + 50, "0.0002", 1_781_740_800_000L));
        c.handleMessage(delta("ETHUSDT", T0 + 100, "2500"));
        c.handleMessage(delta("BTCUSDT", T0 + 150, "65000"));
        c.handleMessage(delta("ETHUSDT", T0 + 1100, "2500"));

        assertThat(out).extracting(f -> f.instrument().base()).containsExactly("ETH", "BTC", "ETH");
    }

    @Test
    void twoReplicasFedTheSameDeltasKeepTheSameRecords() {
        // bucketed on the exchange timestamp, so the replicas (and the nodes) agree and the union of
        // sources still deduplicates; a wall-clock bucket would have kept different deltas on each
        BybitStreamClient a = client(1000);
        BybitStreamClient b = client(1000);
        List<FundingRate> outA = collect(a, ETH);
        List<FundingRate> outB = collect(b, ETH);
        List<String> frames = new ArrayList<>();
        frames.add(snapshot("ETHUSDT", T0, "0.0001", 1_781_740_800_000L));
        for (int i = 1; i < 60; i++) frames.add(delta("ETHUSDT", T0 + i * 100L, "2500." + i));
        frames.forEach(a::handleMessage);
        frames.forEach(b::handleMessage);

        assertThat(outA).hasSize(6);
        assertThat(outA).extracting(FundingRate::timestamp).containsExactlyElementsOf(
                outB.stream().map(FundingRate::timestamp).toList());
    }

    @Test
    void aLateClientStartingMidSecondKeepsTheBucketOfTheExchange() {
        // a reconnected client sees the middle of a second: the first delta it sees is emitted, and
        // the next bucket boundary is the exchange's, not a second after the reconnection
        BybitStreamClient c = client(1000);
        List<FundingRate> out = collect(c, ETH);
        c.handleMessage(snapshot("ETHUSDT", T0 + 700, "0.0001", 1_781_740_800_000L));
        c.handleMessage(delta("ETHUSDT", T0 + 900, "2500"));
        c.handleMessage(delta("ETHUSDT", T0 + 1000, "2500"));

        assertThat(out).extracting(FundingRate::timestamp)
                .containsExactly((T0 + 700) * 1_000L, (T0 + 1000) * 1_000L);
    }

    @Test
    void zeroKeepsEveryDeltaAsBefore() {
        BybitStreamClient c = client(0);
        List<FundingRate> out = collect(c, ETH);
        c.handleMessage(snapshot("ETHUSDT", T0, "0.0001", 1_781_740_800_000L));
        for (int i = 1; i < 10; i++) c.handleMessage(delta("ETHUSDT", T0 + i * 100L, "2500"));

        assertThat(out).hasSize(10);
    }

    @Test
    void aMessageWithoutATimestampIsNeverSuppressedForever() {
        BybitStreamClient c = client(1000);
        List<FundingRate> out = collect(c, ETH);
        String noTs = "{\"topic\":\"tickers.ETHUSDT\",\"data\":{\"symbol\":\"ETHUSDT\",\"fundingRate\":\"0.0001\","
                + "\"nextFundingTime\":\"1781740800000\"}}";
        c.handleMessage(noTs);
        assertThat(out).hasSize(1);
        c.handleMessage(rateOnly("ETHUSDT", 0, "0.0003")); // a change still passes with no timestamp
        assertThat(out).hasSize(2);
    }

    @Test
    void theIntervalComesFromTheEnvironmentValueWithSafeFallbacks() {
        assertThat(BybitStreamClient.resolveFundingMinIntervalMs(null)).isEqualTo(1000);
        assertThat(BybitStreamClient.resolveFundingMinIntervalMs("  ")).isEqualTo(1000);
        assertThat(BybitStreamClient.resolveFundingMinIntervalMs("0")).isZero();
        assertThat(BybitStreamClient.resolveFundingMinIntervalMs("250")).isEqualTo(250);
        assertThat(BybitStreamClient.resolveFundingMinIntervalMs(" 5000 ")).isEqualTo(5000);
        assertThat(BybitStreamClient.resolveFundingMinIntervalMs("abc")).isEqualTo(1000);
        assertThat(BybitStreamClient.resolveFundingMinIntervalMs("-5")).isEqualTo(1000);
    }
}
