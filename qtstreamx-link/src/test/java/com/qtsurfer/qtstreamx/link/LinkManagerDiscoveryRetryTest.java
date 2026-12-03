package com.qtsurfer.qtstreamx.link;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.qtsurfer.qtstreamx.core.client.StreamClient;
import com.qtsurfer.qtstreamx.core.model.Instrument;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.IntFunction;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** A first discovery that yields nothing must not leave the pool empty for good. */
class LinkManagerDiscoveryRetryTest {

  private static final Set<Instrument> INSTRUMENTS =
      Set.of(
          new Instrument("BTC", "USDT"),
          new Instrument("ETH", "USDT"),
          new Instrument("SOL", "USDT"));

  private final AtomicInteger attempts = new AtomicInteger();
  private final List<LinkManagerReconnectAllTest.StubStreamClient> clients =
      new CopyOnWriteArrayList<>();
  private ScheduledExecutorService scheduler;
  private LinkManager manager;

  @BeforeEach
  void setUp() {
    scheduler = Executors.newScheduledThreadPool(2);
  }

  @AfterEach
  void tearDown() {
    if (manager != null) manager.close();
    scheduler.shutdownNow();
  }

  @Test
  void a_failed_first_discovery_is_retried_without_waiting_for_a_refresh() {
    manager =
        manager(
            Duration.ofHours(1),
            attempt ->
                attempt <= 2
                    ? CompletableFuture.failedFuture(new RuntimeException("HTTP 503"))
                    : CompletableFuture.completedFuture(INSTRUMENTS));

    CompletableFuture<Void> started = manager.start().toCompletableFuture();

    assertThat(started).isCompleted();
    assertThat(manager.linkCount()).isZero();
    await().atMost(Duration.ofSeconds(10)).until(() -> manager.connectedLinkCount() == 2);
    assertThat(manager.subscribedInstruments()).isEqualTo(INSTRUMENTS);
  }

  @Test
  void a_cache_that_throws_is_retried_too() {
    manager =
        manager(
            Duration.ofMillis(100),
            attempt -> {
              if (attempt <= 2) throw new IllegalStateException("boom");
              return CompletableFuture.completedFuture(INSTRUMENTS);
            });

    manager.start();

    await().atMost(Duration.ofSeconds(5)).until(() -> manager.connectedLinkCount() == 2);
  }

  @Test
  void a_first_discovery_that_lists_nothing_is_retried_and_partitioned_as_at_start() {
    manager =
        manager(
            Duration.ofHours(1),
            attempt ->
                CompletableFuture.completedFuture(attempt == 1 ? Set.of() : INSTRUMENTS));

    manager.start();

    await().atMost(Duration.ofSeconds(10)).until(() -> manager.connectedLinkCount() == 2);
    // One client per bucket, each connected with its instruments: nothing was added one by one.
    assertThat(clients).hasSize(2);
  }

  @Test
  void closing_while_a_discovery_is_in_flight_builds_nothing() {
    CompletableFuture<Set<Instrument>> pending = new CompletableFuture<>();
    manager = manager(Duration.ofHours(1), attempt -> pending);
    manager.start();

    manager.close();
    pending.complete(INSTRUMENTS);

    assertThat(manager.linkCount()).isZero();
    assertThat(clients).isEmpty();
  }

  @Test
  void closing_while_a_refresh_is_in_flight_opens_nothing_more() {
    // Two full links, so that applying the late answer would have to open a third.
    Set<Instrument> full = new java.util.HashSet<>(INSTRUMENTS);
    full.add(new Instrument("XRP", "USDT"));
    CompletableFuture<Set<Instrument>> pending = new CompletableFuture<>();
    manager =
        manager(
            Duration.ofMillis(100),
            attempt -> attempt == 1 ? CompletableFuture.completedFuture(full) : pending);
    manager.start();
    await().atMost(Duration.ofSeconds(5)).until(() -> manager.connectedLinkCount() == 2);
    await().atMost(Duration.ofSeconds(5)).until(() -> attempts.get() >= 2);

    manager.close();
    Set<Instrument> grown = new java.util.HashSet<>(full);
    grown.add(new Instrument("ADA", "USDT"));
    pending.complete(grown);

    assertThat(manager.linkCount()).isEqualTo(2);
    assertThat(clients).hasSize(2);
  }

  // --------------------------------------------------------------------------

  /** Two instruments per link; {@code answers} gets the number of the discovery attempt, from 1. */
  private LinkManager manager(
      Duration refreshInterval, IntFunction<CompletionStage<Set<Instrument>>> answers) {
    Function<Set<Instrument>, StreamClient> factory =
        bucket -> {
          LinkManagerReconnectAllTest.StubStreamClient client =
              new LinkManagerReconnectAllTest.StubStreamClient();
          clients.add(client);
          return client;
        };
    InstrumentsCache cache =
        new InstrumentsCache() {
          @Override
          public String exchangeKey() {
            return "binance-spot";
          }

          @Override
          public CompletionStage<Set<Instrument>> refresh() {
            return answers.apply(attempts.incrementAndGet());
          }

          @Override
          public Set<Instrument> snapshot() {
            return Set.of();
          }

          @Override
          public boolean isLoaded() {
            return false;
          }
        };
    return new LinkManager(
            new LinkManager.Configuration(
                "binance-spot",
                WsLimits.binanceSpot(),
                Set.of(Link.Subscription.KLINE),
                "1s",
                2, // targetStreamsPerLink
                1, // streamsPerInstrument
                refreshInterval,
                Duration.ZERO,
                factory),
            cache,
            scheduler)
        .onKline(k -> {});
  }
}
