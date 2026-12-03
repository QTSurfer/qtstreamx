package com.qtsurfer.qtstreamx.link;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.qtsurfer.qtstreamx.core.client.StreamClient;
import com.qtsurfer.qtstreamx.core.model.Instrument;
import java.time.Duration;
import java.util.ArrayList;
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

/** A refresh that takes the last instrument away from a link must also take the link away. */
class LinkManagerEmptyLinkTest {

  private static final Instrument BTC = new Instrument("BTC", "USDT");
  private static final Instrument ETH = new Instrument("ETH", "USDT");
  private static final Instrument SOL = new Instrument("SOL", "USDT");
  private static final Instrument XRP = new Instrument("XRP", "USDT");

  private final AtomicReference<Set<Instrument>> listed = new AtomicReference<>();
  private final List<StrictClient> clients = new CopyOnWriteArrayList<>();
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
  void a_link_left_without_instruments_is_closed_and_forgotten() {
    startWithTwoLinks();

    listed.set(onFirstLink());

    await().atMost(Duration.ofSeconds(5)).until(() -> manager.linkCount() == 1);
    assertThat(manager.connectedLinkCount()).isEqualTo(1);
    assertThat(manager.openClientCount()).isEqualTo(1);

    // Whatever reconnects the pool afterwards must not build a client with nothing to subscribe.
    int before = clients.size();
    manager.reconnectAll();
    await().atMost(Duration.ofSeconds(5)).until(() -> clients.size() == before + 1);
    await().atMost(Duration.ofSeconds(5)).until(() -> manager.connectedLinkCount() == 1);
    assertThat(clients.get(before).subscriptions()).isNotEmpty();
  }

  @Test
  void a_link_that_keeps_an_instrument_stays() {
    startWithTwoLinks();
    Set<Instrument> remaining = new java.util.HashSet<>(listed.get());
    remaining.remove(onFirstLink().iterator().next());

    listed.set(Set.copyOf(remaining));

    await()
        .atMost(Duration.ofSeconds(5))
        .until(() -> manager.subscribedInstruments().equals(remaining));
    assertThat(manager.linkCount()).isEqualTo(2);
  }

  @Test
  void a_refresh_that_lists_nothing_changes_nothing() {
    startWithTwoLinks();
    Set<Instrument> held = listed.get();
    int before = clients.size();
    int refreshed = refreshes.get();

    listed.set(Set.of());

    await().atMost(Duration.ofSeconds(5)).until(() -> refreshes.get() >= refreshed + 3);
    assertThat(manager.linkCount()).isEqualTo(2);
    assertThat(manager.connectedLinkCount()).isEqualTo(2);
    assertThat(manager.subscribedInstruments()).isEqualTo(held);
    assertThat(clients).hasSize(before);
  }

  @Test
  void instruments_listed_after_a_link_was_closed_are_captured() {
    startWithTwoLinks();
    Set<Instrument> first = onFirstLink();
    listed.set(first);
    await().atMost(Duration.ofSeconds(5)).until(() -> manager.linkCount() == 1);

    Set<Instrument> grown = new java.util.HashSet<>(first);
    grown.add(XRP);
    listed.set(Set.copyOf(grown));

    await().atMost(Duration.ofSeconds(5)).until(() -> manager.connectedLinkCount() == 2);
    assertThat(manager.subscribedInstruments()).isEqualTo(grown);
  }

  // --------------------------------------------------------------------------

  /** Three instruments at two per link: one full link and one holding a single instrument. */
  private void startWithTwoLinks() {
    listed.set(Set.of(BTC, ETH, SOL));
    Function<Set<Instrument>, StreamClient> factory =
        bucket -> {
          StrictClient client = new StrictClient();
          clients.add(client);
          return client;
        };
    manager =
        new LinkManager(
                new LinkManager.Configuration(
                    "binance-spot",
                    WsLimits.binanceSpot(),
                    Set.of(Link.Subscription.KLINE),
                    "1s",
                    2, // targetStreamsPerLink
                    1, // streamsPerInstrument
                    Duration.ofMillis(100),
                    Duration.ZERO,
                    factory),
                new ListedCache(),
                scheduler)
            .onKline(k -> {});
    manager.start();
    await().atMost(Duration.ofSeconds(5)).until(() -> manager.connectedLinkCount() == 2);
  }

  /** The instruments of the full link, read from the client that subscribed two. */
  private Set<Instrument> onFirstLink() {
    return clients.stream()
        .map(StrictClient::subscriptions)
        .filter(s -> s.size() == 2)
        .findFirst()
        .map(s -> Set.copyOf(new ArrayList<>(s)))
        .orElseThrow();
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

  /** Like the exchange clients, refuses to connect with nothing subscribed. */
  private static final class StrictClient extends LinkManagerReconnectAllTest.StubStreamClientBase {
    Set<Instrument> subscriptions() {
      return Set.copyOf(klineSubscriptions.keySet());
    }

    @Override
    public void connect() {
      if (klineSubscriptions.isEmpty()) {
        throw new IllegalStateException("No subscriptions registered");
      }
      super.connect();
    }
  }
}
