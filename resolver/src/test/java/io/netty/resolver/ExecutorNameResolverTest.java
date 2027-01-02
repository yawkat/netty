/*
 * Copyright 2027 The Netty Project
 *
 * The Netty Project licenses this file to you under the Apache License,
 * version 2.0 (the "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */
package io.netty.resolver;

import io.netty.util.concurrent.DefaultEventExecutor;
import io.netty.util.concurrent.EventExecutor;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.GlobalEventExecutor;
import io.netty.util.concurrent.ImmediateEventExecutor;
import io.netty.util.concurrent.Promise;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(30)
public class ExecutorNameResolverTest {

    private final BlockingQueue<Runnable> lookups = new LinkedBlockingQueue<>();
    private DefaultEventExecutor executor;

    @BeforeEach
    public void setUp() {
        executor = new DefaultEventExecutor();
    }

    @AfterEach
    public void tearDown() {
        executor.shutdownGracefully(0, 0, TimeUnit.MILLISECONDS);
    }

    @Test
    public void resolveRunsLookupOnExecutor() throws Exception {
        ExecutorNameResolver resolver = new ExecutorNameResolver(executor, lookups::add);
        Future<InetAddress> future = resolver.resolve("localhost");
        assertThat(lookups).hasSize(1);
        assertThat(future.isDone()).isFalse();

        lookups.take().run();
        assertThat(future.get()).isEqualTo(InetAddress.getByName("localhost"));
    }

    @Test
    public void resolveAllRunsLookupOnExecutor() throws Exception {
        ExecutorNameResolver resolver = new ExecutorNameResolver(executor, lookups::add);
        Future<List<InetAddress>> future = resolver.resolveAll("localhost");
        assertThat(lookups).hasSize(1);
        assertThat(future.isDone()).isFalse();

        lookups.take().run();
        assertThat(future.get()).isEqualTo(Arrays.asList(InetAddress.getAllByName("localhost")));
    }

    @Test
    public void addressesNeedNoLookup() throws Exception {
        ExecutorNameResolver resolver = new ExecutorNameResolver(executor, command -> {
            throw new RejectedExecutionException();
        });
        for (String host : new String[] { "127.0.0.1", "::1", "[::1]", "", null }) {
            assertThat(resolver.resolve(host).get()).isEqualTo(InetAddress.getByName(host));
            assertThat(resolver.resolveAll(host).get()).isEqualTo(Arrays.asList(InetAddress.getAllByName(host)));
        }

        assertThat(resolver.pending).isEmpty();

        resolver.close();
        assertThat(resolver.resolve("127.0.0.1").await().cause()).isInstanceOf(UnknownHostException.class);
    }

    @Test
    public void scopedAddressesRunLookupOnExecutor() {
        ExecutorNameResolver resolver = new ExecutorNameResolver(executor, lookups::add);
        resolver.resolve("fe80::1%eth0");
        resolver.resolve("[fe80::1%eth0]");
        assertThat(lookups).hasSize(2);
    }

    @Test
    public void failedLookupFailsResolve() throws Exception {
        ExecutorNameResolver resolver = new ExecutorNameResolver(executor, lookups::add);
        // Not a valid host name, so this doesn't need a name server.
        Future<InetAddress> future = resolver.resolve("[");
        lookups.take().run();
        assertThat(future.await().cause()).isInstanceOf(UnknownHostException.class);
    }

    @Test
    public void rejectedLookupFailsResolve() throws Exception {
        ExecutorNameResolver resolver = new ExecutorNameResolver(executor, command -> {
            throw new RejectedExecutionException();
        });
        assertThat(resolver.resolve("localhost").await().cause()).isInstanceOf(RejectedExecutionException.class);
    }

    @Test
    public void rejectedLookupAfterConcurrentClose() throws Exception {
        ExecutorNameResolver[] resolver = new ExecutorNameResolver[1];
        resolver[0] = new ExecutorNameResolver(executor, command -> {
            resolver[0].close();
            throw new RejectedExecutionException();
        });
        assertThat(resolver[0].resolve("localhost").await().cause()).isInstanceOf(UnknownHostException.class);
    }

    @Test
    public void closeFailsPendingAndFutureResolves() throws Exception {
        ExecutorNameResolver resolver = new ExecutorNameResolver(executor, lookups::add);
        Future<InetAddress> resolve = resolver.resolve("localhost");
        Future<List<InetAddress>> resolveAll = resolver.resolveAll("localhost");

        resolver.close();
        assertThat(resolve.await().cause()).isInstanceOf(UnknownHostException.class);
        assertThat(resolveAll.await().cause()).isInstanceOf(UnknownHostException.class);
        // The late lookups are ignored.
        assertThat(lookups).hasSize(2);
        lookups.take().run();
        lookups.take().run();

        assertThat(resolver.resolve("localhost").await().cause()).isInstanceOf(UnknownHostException.class);
        assertThat(lookups).isEmpty();
    }

    @Test
    public void lateLookupSubmitsNothing() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch gate = new CountDownLatch(1);
        try {
            executor.submit(() -> {
                started.countDown();
                gate.await();
                return null;
            });
            started.await();
            ExecutorNameResolver resolver = new ExecutorNameResolver(executor, lookups::add);
            resolver.resolve("localhost").cancel(false);
            // This one is cancelled while its lookup runs.
            Promise<InetAddress> promise = executor.newPromise();
            resolver.lookup("localhost", promise, () -> {
                promise.cancel(false);
                return InetAddress.getLoopbackAddress();
            });

            // The executor is blocked, so each task that is submitted to it stays in the queue.
            int pendingTasks = executor.pendingTasks();
            assertThat(lookups).hasSize(2);
            lookups.take().run();
            assertThat(executor.pendingTasks()).isEqualTo(pendingTasks);
            lookups.take().run();
            // Only the notification of the listener.
            assertThat(executor.pendingTasks()).isEqualTo(pendingTasks + 1);
            assertThat(resolver.pending).isEmpty();
        } finally {
            gate.countDown();
        }
    }

    @Test
    public void completedResolvesAreRemoved() throws Exception {
        ExecutorNameResolver resolver = new ExecutorNameResolver(executor, lookups::add);
        Future<InetAddress> resolved = resolver.resolve("localhost");
        lookups.take().run();
        resolved.await();
        // The lookup of this one never runs.
        resolver.resolve("localhost").cancel(false);

        // Wait for the listeners.
        executor.submit(() -> { }).await();
        assertThat(resolver.pending).isEmpty();
    }

    @Test
    public void closeFailsResolveWithUndeliveredResult() throws Exception {
        CountDownLatch gate = new CountDownLatch(1);
        try {
            executor.submit(() -> {
                gate.await();
                return null;
            });
            ExecutorNameResolver resolver = new ExecutorNameResolver(executor, lookups::add);
            Future<InetAddress> future = resolver.resolve("localhost");
            // The lookup is done, but the executor is blocked, so the listeners can't be notified yet.
            lookups.take().run();

            resolver.close();
            assertThat(future.cause()).isInstanceOf(UnknownHostException.class);
        } finally {
            gate.countDown();
        }
    }

    @Test
    public void lookupAfterExecutorShutdownCompletesResolve() throws Exception {
        ExecutorNameResolver resolver = new ExecutorNameResolver(executor, lookups::add);
        Future<InetAddress> future = resolver.resolve("localhost");
        executor.shutdownGracefully(0, 0, TimeUnit.MILLISECONDS).await();

        lookups.take().run();
        assertThat(future.isSuccess()).isTrue();
    }

    @Test
    public void closedGroupCreatesNoResolver() {
        ExecutorAddressResolverGroup group = new ExecutorAddressResolverGroup(lookups::add);
        group.close();
        assertThatThrownBy(() -> group.getResolver(executor)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    public void groupRejectsExecutorThatCannotBeTerminated() {
        try (ExecutorAddressResolverGroup group = new ExecutorAddressResolverGroup(lookups::add)) {
            EventExecutor[] executors = { ImmediateEventExecutor.INSTANCE, GlobalEventExecutor.INSTANCE };
            for (EventExecutor unsupported : executors) {
                assertThatThrownBy(() -> group.getResolver(unsupported))
                        .isInstanceOf(IllegalStateException.class)
                        .hasCauseInstanceOf(IllegalArgumentException.class);
            }
        }
    }

    @Test
    public void groupCloseFailsPendingResolve() throws Exception {
        try (ExecutorAddressResolverGroup group = new ExecutorAddressResolverGroup(lookups::add)) {
            Future<InetSocketAddress> future = group.getResolver(executor)
                    .resolve(InetSocketAddress.createUnresolved("localhost", 80));
            assertThat(lookups).hasSize(1);

            group.close();
            assertThat(future.await().cause()).isInstanceOf(UnknownHostException.class);
        }
    }
}
