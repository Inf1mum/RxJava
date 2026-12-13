/*
 * Copyright (c) 2016-present, RxJava Contributors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in
 * compliance with the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License is
 * distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See
 * the License for the specific language governing permissions and limitations under the License.
 */

package io.reactivex.rxjava4.internal.operators.streamable;

import static org.junit.jupiter.api.Assertions.*;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

import org.junit.jupiter.api.*;

import io.reactivex.rxjava4.core.*;
import io.reactivex.rxjava4.disposables.StreamerCancellation;
import io.reactivex.rxjava4.exceptions.*;
import io.reactivex.rxjava4.functions.Consumer;

public class StreamableBlockingSubscribeTest extends StreamableBaseTest {

    /**
     * A Flow.Subscriber that records every signal it receives, optionally requesting up front,
     * canceling its subscription with the first item, crashing from {@link #onNext} and/or
     * crashing from {@link #onSubscribe}.
     */
    static final class RelaySubscriber implements Flow.Subscriber<Integer> {
        final AtomicReference<Flow.Subscription> subscription = new AtomicReference<>();
        final List<Integer> items = Collections.synchronizedList(new ArrayList<>());
        final AtomicReference<Throwable> error = new AtomicReference<>();
        final AtomicInteger subscribed = new AtomicInteger();
        final AtomicBoolean completed = new AtomicBoolean();
        final boolean cancelOnFirst;
        final Throwable crashFromOnNext;
        final Throwable crashFromOnSubscribe;
        final boolean requestUpfront;

        RelaySubscriber() {
            this(false, null, null, false);
        }

        RelaySubscriber(boolean cancelOnFirst, Throwable crashFromOnNext) {
            this(cancelOnFirst, crashFromOnNext, null, false);
        }

        RelaySubscriber(boolean cancelOnFirst, Throwable crashFromOnNext,
                Throwable crashFromOnSubscribe, boolean requestUpfront) {
            this.cancelOnFirst = cancelOnFirst;
            this.crashFromOnNext = crashFromOnNext;
            this.crashFromOnSubscribe = crashFromOnSubscribe;
            this.requestUpfront = requestUpfront;
        }

        @Override
        public void onSubscribe(Flow.Subscription s) {
            subscribed.getAndIncrement();
            subscription.set(s);
            if (crashFromOnSubscribe != null) {
                throw Exceptions.propagate(crashFromOnSubscribe);
            }
            if (requestUpfront) {
                s.request(1000);
            }
        }

        @Override
        public void onNext(Integer item) {
            items.add(item);
            if (crashFromOnNext != null) {
                throw Exceptions.propagate(crashFromOnNext);
            }
            if (cancelOnFirst && items.size() == 1) {
                subscription.get().cancel();
            }
        }

        @Override
        public void onError(Throwable t) {
            error.set(t);
        }

        @Override
        public void onComplete() {
            completed.set(true);
        }
    }

    /**
     * A source whose {@link Streamer#next()} and {@link Streamer#finish()} both fail
     * so the engine has to combine the two errors.
     */
    static final class BrokenStreamable implements Streamable<Integer> {
        @Override
        public Streamer<Integer> stream(StreamerCancellation cancellation) {
            return new BrokenStreamer();
        }
    }

    static final class BrokenStreamer implements Streamer<Integer> {
        @Override
        public CompletionStage<Boolean> next() {
            return CompletableFuture.failedStage(new TestException("next"));
        }

        @Override
        public Integer current() {
            return null;
        }

        @Override
        public CompletionStage<Void> finish() {
            return CompletableFuture.failedFuture(new TestException("finish"));
        }
    }

    /**
     * A source that hands over a null {@link Streamer#current()} value to exercise
     * the consumer-side null rejection.
     */
    static final class NullItemStreamable implements Streamable<Integer> {
        @Override
        public Streamer<Integer> stream(StreamerCancellation cancellation) {
            return new NullItemStreamer();
        }
    }

    static final class NullItemStreamer implements Streamer<Integer> {
        int index;

        @Override
        public CompletionStage<Boolean> next() {
            return index++ == 0 ? Streamer.NEXT_TRUE : Streamer.NEXT_FALSE;
        }

        @Override
        public Integer current() {
            return null;
        }

        @Override
        public CompletionStage<Void> finish() {
            return Streamer.FINISHED;
        }
    }

    /**
     * A source that relays one item and then fails both its {@link Streamer#next()}
     * and its {@link Streamer#finish()}.
     */
    static final class OneItemThenBrokenStreamable implements Streamable<Integer> {
        @Override
        public Streamer<Integer> stream(StreamerCancellation cancellation) {
            return new OneItemThenBrokenStreamer();
        }
    }

    static final class OneItemThenBrokenStreamer implements Streamer<Integer> {
        int index;

        @Override
        public CompletionStage<Boolean> next() {
            if (index++ == 0) {
                return Streamer.NEXT_TRUE;
            }
            return CompletableFuture.failedStage(new TestException("next"));
        }

        @Override
        public Integer current() {
            return 1;
        }

        @Override
        public CompletionStage<Void> finish() {
            return CompletableFuture.failedFuture(new TestException("finish"));
        }
    }

    @Test
    public void blockingSubscribeNoArgRelaysItemsAndCompletes() {
        Streamable.range(1, 5).blockingSubscribe();

        Streamable.<Integer>empty().blockingSubscribe();
    }

    @Test
    public void blockingSubscribeNoArgRethrowsUpstreamError() {
        var ex = assertThrows(TestException.class, () -> {
            Streamable.<Integer>error(new TestException("test")).blockingSubscribe();
        });

        assertEquals("test", ex.getMessage());
    }

    @Test
    public void blockingSubscribeConsumerRelaysAllItems() {
        var list = new ArrayList<Integer>();

        Streamable.range(1, 5).blockingSubscribe(list::add);

        assertEquals(List.of(1, 2, 3, 4, 5), list);
    }

    @Test
    public void blockingSubscribeConsumerMissingOnErrorRoutesToHandler() throws Throwable {
        withErrorTracking(errors -> {
            var list = new ArrayList<Integer>();

            // The error is not swallowed but routed to the global error handler, like on Flowable.
            assertDoesNotThrow(() -> {
                Streamable.<Integer>error(new TestException("test")).blockingSubscribe(list::add);
            });

            assertTrue(list.isEmpty(), "unexpected items: " + list);
            assertEquals(1, errors.size(), "one undeliverable expected: " + errors);
            assertTrue(errors.get(0) instanceof OnErrorNotImplementedException, "" + errors.get(0));
            var cause = errors.get(0).getCause();
            assertTrue(cause instanceof TestException, "" + cause);
            assertEquals("test", cause.getMessage());
        });
    }

    @Test
    public void blockingSubscribeTwoArgsErrorDeliveredToOnError() {
        var list = new ArrayList<Integer>();
        var error = new AtomicReference<Throwable>();

        Streamable.<Integer>error(new TestException("test"))
        .blockingSubscribe(list::add, error::set);

        assertTrue(list.isEmpty(), "unexpected items: " + list);
        assertTrue(error.get() instanceof TestException, "" + error.get());
        assertEquals("test", error.get().getMessage());
    }

    @Test
    public void blockingSubscribeTwoArgsRelaysAllItems() {
        var list = new ArrayList<Integer>();
        var error = new AtomicReference<Throwable>();

        Streamable.range(1, 5)
        .blockingSubscribe(list::add, error::set);

        assertEquals(List.of(1, 2, 3, 4, 5), list);
        assertNull(error.get(), "unexpected error: " + error.get());
    }

    @Test
    public void blockingSubscribeThreeArgsRelaysAllItemsAndCompletes() {
        var list = new ArrayList<Integer>();
        var error = new AtomicReference<Throwable>();
        var completed = new AtomicBoolean();

        Streamable.range(1, 5)
        .blockingSubscribe(list::add, error::set, () -> completed.set(true));

        assertEquals(List.of(1, 2, 3, 4, 5), list);
        assertNull(error.get(), "unexpected error: " + error.get());
        assertTrue(completed.get(), "onComplete not invoked");
    }

    @Test
    public void blockingSubscribeThreeArgsErrorDeliveredNoCompletion() {
        var error = new AtomicReference<Throwable>();
        var completed = new AtomicBoolean();

        Streamable.<Integer>error(new TestException("test"))
        .blockingSubscribe(_ -> { }, error::set, () -> completed.set(true));

        assertTrue(error.get() instanceof TestException, "" + error.get());
        assertEquals("test", error.get().getMessage());
        assertFalse(completed.get(), "onComplete invoked after onError");
    }

    @Test
    public void blockingSubscribeOnNextCrashRoutedToOnError() {
        var error = new AtomicReference<Throwable>();
        var completed = new AtomicBoolean();

        Streamable.range(1, 5)
        .blockingSubscribe(v -> {
            throw new TestException("crash" + v);
        }, error::set, () -> completed.set(true));

        assertTrue(error.get() instanceof TestException, "" + error.get());
        assertEquals("crash1", error.get().getMessage());
        assertFalse(completed.get(), "onComplete invoked after onError");
    }

    @Test
    public void blockingSubscribeOnErrorCrashPropagates() {
        var ex = assertThrows(RuntimeException.class, () -> {
            Streamable.<Integer>error(new TestException("test"))
            .blockingSubscribe(_ -> { }, e -> {
                throw new RuntimeException("boom");
            }, () -> { });
        });

        assertEquals("boom", ex.getMessage());
    }

    @Test
    public void blockingSubscribeOnCompleteCrashPropagates() {
        var ex = assertThrows(TestException.class, () -> {
            Streamable.just(1)
            .blockingSubscribe(_ -> { }, _ -> { }, () -> {
                throw new TestException("boom");
            });
        });

        assertEquals("boom", ex.getMessage());
    }

    @Test
    public void blockingSubscribeSubscriberRelaysAllItems() {
        var sub = new RelaySubscriber();

        Streamable.range(1, 5).blockingSubscribe(sub);

        assertEquals(1, sub.subscribed.get(), "onSubscribe not invoked exactly once");
        assertTrue(sub.subscription.get() != null, "no subscription delivered");
        assertEquals(List.of(1, 2, 3, 4, 5), sub.items);
        assertNull(sub.error.get(), "unexpected error: " + sub.error.get());
        assertTrue(sub.completed.get(), "onComplete not invoked");
    }

    @Test
    public void blockingSubscribeSubscriberReceivesError() {
        var sub = new RelaySubscriber();

        Streamable.<Integer>error(new TestException("test")).blockingSubscribe(sub);

        assertTrue(sub.items.isEmpty(), "unexpected items: " + sub.items);
        assertTrue(sub.error.get() instanceof TestException, "" + sub.error.get());
        assertEquals("test", sub.error.get().getMessage());
        assertFalse(sub.completed.get(), "onComplete invoked after onError");
    }

    @Test
    public void blockingSubscribeSubscriberCancelStopsTheSequence() {
        var sub = new RelaySubscriber(true, null);

        Streamable.range(1, 5).blockingSubscribe(sub);

        assertEquals(List.of(1), sub.items, "items relayed after cancellation: " + sub.items);
        assertNull(sub.error.get(), "unexpected error: " + sub.error.get());
        assertFalse(sub.completed.get(), "onComplete invoked after cancellation");
    }

    @Test
    public void blockingSubscribeSubscriberOnNextCrashPropagates() {
        var sub = new RelaySubscriber(false, new TestException("crash1"));

        var ex = assertThrows(TestException.class, () -> {
            Streamable.range(1, 5).blockingSubscribe(sub);
        });

        assertEquals("crash1", ex.getMessage());
        assertNull(sub.error.get(), "onError invoked after an onNext crash: " + sub.error.get());
        assertFalse(sub.completed.get(), "onComplete invoked after an onNext crash");
    }

    @Test
    public void blockingSubscribeUpstreamErrorCombinedWithFinishCrash() throws Throwable {
        var error = new AtomicReference<Throwable>();

        new BrokenStreamable()
        .blockingSubscribe(_ -> { }, error::set, () -> { });

        assertTrue(error.get() instanceof TestException, "" + error.get());
        assertEquals("next", error.get().getMessage());
        assertEquals(1, error.get().getSuppressed().length, "the finish crash was not attached");
        assertEquals("finish", error.get().getSuppressed()[0].getMessage());
    }

    @Test
    public void blockingSubscribeNullElementRoutedToOnError() throws Throwable {
        var error = new AtomicReference<Throwable>();
        var completed = new AtomicBoolean();

        new NullItemStreamable()
        .blockingSubscribe(_ -> { }, error::set, () -> completed.set(true));

        assertTrue(error.get() instanceof NullPointerException, "" + error.get());
        assertTrue(error.get().getMessage().contains(NullItemStreamable.class.getSimpleName()),
                error.get().getMessage());
        assertFalse(completed.get(), "onComplete invoked after onError");
    }

    @Test
    public void blockingSubscribeCheckedOnCompleteCrashWrapped() {
        var ex = assertThrows(RuntimeException.class, () -> {
            Streamable.just(1)
            .blockingSubscribe(_ -> { }, _ -> { }, () -> {
                throw new Exception("checked");
            });
        });

        assertTrue(ex.getCause() instanceof Exception, "" + ex.getCause());
        assertEquals("checked", ex.getCause().getMessage());
    }

    @Test
    public void blockingSubscribeSubscriberRequestIsNoOp() {
        var sub = new RelaySubscriber(false, null, null, true);

        Streamable.range(1, 5).blockingSubscribe(sub);

        assertEquals(1, sub.subscribed.get(), "onSubscribe not invoked exactly once");
        assertEquals(List.of(1, 2, 3, 4, 5), sub.items, "request() changed the pull-driven delivery");
        assertTrue(sub.completed.get(), "onComplete not invoked");
    }

    @Test
    public void blockingSubscribeSubscriberOnSubscribeCrashPropagates() {
        var sub = new RelaySubscriber(false, null, new RuntimeException("boom"), false);

        var ex = assertThrows(RuntimeException.class, () -> {
            new BrokenStreamable().blockingSubscribe(sub);
        });

        assertEquals("boom", ex.getMessage());
        assertEquals(1, ex.getSuppressed().length, "the finish crash was not attached");
        assertEquals("finish", ex.getSuppressed()[0].getCause().getMessage());
        assertTrue(sub.items.isEmpty(), "items relayed after an onSubscribe crash: " + sub.items);
        assertNull(sub.error.get(), "onError invoked after an onSubscribe crash: " + sub.error.get());
        assertFalse(sub.completed.get(), "onComplete invoked after an onSubscribe crash");
    }

    @Test
    public void blockingSubscribeSubscriberOnNextCrashCombinesWithFinishCrash() {
        var sub = new RelaySubscriber(false, new TestException("crash1"));

        var ex = assertThrows(TestException.class, () -> {
            new OneItemThenBrokenStreamable().blockingSubscribe(sub);
        });

        assertEquals("crash1", ex.getMessage());
        assertEquals(1, ex.getSuppressed().length, "the finish crash was not attached");
        assertTrue(ex.getSuppressed()[0] instanceof CompletionException, "" + ex.getSuppressed()[0]);
        assertEquals("finish", ex.getSuppressed()[0].getCause().getMessage());
        assertNull(sub.error.get(), "onError invoked after an onNext crash: " + sub.error.get());
        assertFalse(sub.completed.get(), "onComplete invoked after an onNext crash");
    }

    @Test
    public void blockingSubscribeNullArguments() {
        var next = new ArrayList<Integer>();

        assertThrows(NullPointerException.class, () -> {
            Streamable.just(1).blockingSubscribe((Consumer<Integer>)null);
        });

        assertThrows(NullPointerException.class, () -> {
            Streamable.just(1).blockingSubscribe((Flow.Subscriber<Integer>)null);
        });

        assertThrows(NullPointerException.class, () -> {
            Streamable.just(1).blockingSubscribe((Consumer<Integer>)null, _ -> { });
        });

        assertThrows(NullPointerException.class, () -> {
            Streamable.just(1).blockingSubscribe(next::add, (Consumer<Throwable>)null);
        });

        assertThrows(NullPointerException.class, () -> {
            Streamable.just(1).blockingSubscribe((Consumer<Integer>)null, _ -> { }, () -> { });
        });

        assertThrows(NullPointerException.class, () -> {
            Streamable.just(1).blockingSubscribe(next::add, (Consumer<Throwable>)null, () -> { });
        });

        assertThrows(NullPointerException.class, () -> {
            Streamable.just(1).blockingSubscribe(next::add, _ -> { }, null);
        });
    }
}
