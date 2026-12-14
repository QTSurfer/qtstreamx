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
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** An instrument added ahead of discovery is captured at once, and discovery still has the last word. */
class LinkManagerAddInstrumentTest {

  private static final Instrument BTC = new Instrument("BTC", "USDT");
  private static final Instrument ETH = new Instrument("ETH", "USDT");
  private static final Instrument NEW = new Instrument("NEW", "USDT");
  private static final Instrument NEWER = new Instrument("NEWER", "USDT");

  private final AtomicReference<Set<Instrument>> listed = new AtomicReference<>(Set.of(BTC));
  private final List<Client> clients = new CopyOnWriteArrayList<>();
  private final AtomicInteger refreshes = new AtomicInteger();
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
  void it_goes_to_a_link_with_room_once() {
    start(Duration.ofMinutes(5));

    assertThat(manager.addInstrument(NEW)).isTrue();
    assertThat(manager.addInstrument(NEW)).isFalse();
    assertThat(manager.addInstrument(BTC)).isFalse();

    assertThat(manager.subscribedInstruments()).containsExactlyInAnyOrder(BTC, NEW);
    assertThat(manager.linkCount()).isEqualTo(1);
    assertThat(clients.get(0).subscriptions()).contains(NEW);
  }

  @Test
  void with_every_link_full_it_opens_another() {
    listed.set(Set.of(BTC, ETH));
    start(Duration.ofMinutes(5));

    assertThat(manager.addInstrument(NEW)).isTrue();

    await().atMost(Duration.ofSeconds(5)).until(() -> manager.connectedLinkCount() == 2);
    assertThat(manager.subscribedInstruments()).containsExactlyInAnyOrder(BTC, ETH, NEW);
  }

  @Test
  void a_refresh_in_flight_does_not_retire_it_but_a_later_one_that_does_not_list_it_does() {
    start(Duration.ofSeconds(1));
    long added = System.nanoTime();
    int before = refreshes.get();

    manager.addInstrument(NEW);

    await().atMost(Duration.ofSeconds(5)).until(() -> refreshes.get() > before);
    if (System.nanoTime() - added < Duration.ofSeconds(1).toNanos()) {
      assertThat(manager.subscribedInstruments()).contains(NEW);
    }
    await().atMost(Duration.ofSeconds(5)).until(() -> !manager.subscribedInstruments().contains(NEW));
    assertThat(manager.subscribedInstruments()).containsExactly(BTC);
  }

  @Test
  void one_that_discovery_lists_stays() {
    start(Duration.ofMillis(100));
    manager.addInstrument(NEWER);
    listed.set(Set.of(BTC, NEWER));
    int before = refreshes.get();

    await().atMost(Duration.ofSeconds(5)).until(() -> refreshes.get() >= before + 4);

    assertThat(manager.subscribedInstruments()).containsExactlyInAnyOrder(BTC, NEWER);
  }

  @Test
  void nothing_is_added_without_a_pool_or_after_close() {
    manager = build(Duration.ofMinutes(5));
    assertThat(manager.addInstrument(NEW)).isFalse();

    manager.start();
    await().atMost(Duration.ofSeconds(5)).until(() -> manager.connectedLinkCount() == 1);
    manager.close();
    assertThat(manager.addInstrument(NEW)).isFalse();
    assertThat(manager.subscribedInstruments()).doesNotContain(NEW);
  }

  // --------------------------------------------------------------------------

  private void start(Duration refresh) {
    manager = build(refresh);
    manager.start();
    // connected, and the pool open to additions
    await().atMost(Duration.ofSeconds(5)).until(() -> manager.connectedLinkCount() >= 1);
    await().pollDelay(Duration.ofMillis(50)).until(() -> true);
  }

  private LinkManager build(Duration refresh) {
    Function<Set<Instrument>, StreamClient> factory =
        bucket -> {
          Client client = new Client();
          clients.add(client);
          return client;
        };
    return new LinkManager(
            new LinkManager.Configuration(
                "binance-spot",
                WsLimits.binanceSpot(),
                Set.of(Link.Subscription.KLINE),
                "1s",
                2, // targetStreamsPerLink
                1, // streamsPerInstrument
                refresh,
                Duration.ZERO,
                factory),
            new ListedCache(),
            scheduler)
        .onKline(k -> {});
  }

  private final class ListedCache implements InstrumentsCache {
    @Override
    public String exchangeKey() {
      return "binance-spot";
    }

    @Override
    public CompletionStage<Set<Instrument>> refresh() {
      refreshes.incrementAndGet();
      return CompletableFuture.completedFuture(listed.get());
    }

    @Override
    public Set<Instrument> snapshot() {
      return listed.get();
    }

    @Override
    public boolean isLoaded() {
      return true;
    }
  }

  private static final class Client extends LinkManagerReconnectAllTest.StubStreamClientBase {
    Set<Instrument> subscriptions() {
      return Set.copyOf(klineSubscriptions.keySet());
    }
  }
}
