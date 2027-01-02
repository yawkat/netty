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

import io.netty.util.NetUtil;
import io.netty.util.concurrent.EventExecutor;
import io.netty.util.concurrent.Promise;
import io.netty.util.internal.SocketUtils;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;

import static io.netty.util.internal.ObjectUtil.checkNotNull;

/**
 * A {@link InetNameResolver} that resolves using JDK's built-in domain name lookup mechanism, like
 * {@link DefaultNameResolver}, but runs the blocking lookups on a separate {@link Executor} instead of the
 * {@link EventExecutor}. Empty host names and IP addresses in the usual notation need no lookup, so they don't use the
 * {@link Executor}. IPv6 addresses with a scope do, because the JDK may have to search the network interfaces.
 * <p>
 * This resolver does not limit the number of concurrent or waiting lookups, the given {@link Executor} has to do that
 * if necessary. It must run each lookup on another thread without blocking the caller, or reject it by throwing an
 * exception, which fails the resolution. So don't use it with a {@code CallerRunsPolicy}, which blocks the calling
 * thread, or with a policy that silently discards lookups, as these resolutions only complete on {@link #close()}.
 * {@link java.util.concurrent.ExecutorService#shutdownNow()} usually discards the waiting lookups, too. Note that a
 * lookup may pin the carrier thread if it is run by a virtual thread.
 * <p>
 * {@link #close() Close} this resolver before the {@link EventExecutor} is shut down. Otherwise the listeners of
 * pending resolutions can't be notified anymore. They can also be lost if the {@link EventExecutor} rejects tasks
 * because its queue is full. The queue is unbounded by default.
 */
public class ExecutorNameResolver extends InetNameResolver {

    private final Executor lookupExecutor;
    // Package-private for testing.
    final Set<Promise<?>> pending = ConcurrentHashMap.newKeySet();
    private volatile boolean closed;

    /**
     * @param executor          the {@link EventExecutor} which is used to notify the listeners of the {@link Promise}
     *                          returned by {@link #resolve(String)}.
     * @param lookupExecutor    the {@link Executor} which is used to run the blocking lookups. It is not shut down by
     *                          {@link #close()}.
     */
    public ExecutorNameResolver(EventExecutor executor, Executor lookupExecutor) {
        super(executor);
        this.lookupExecutor = checkNotNull(lookupExecutor, "lookupExecutor");
    }

    @Override
    protected void doResolve(final String inetHost, Promise<InetAddress> promise) throws Exception {
        lookup(inetHost, promise, () -> SocketUtils.addressByName(inetHost));
    }

    @Override
    protected void doResolveAll(final String inetHost, Promise<List<InetAddress>> promise) throws Exception {
        lookup(inetHost, promise, () -> Arrays.asList(SocketUtils.allAddressesByName(inetHost)));
    }

    // Package-private for testing.
    <T> void lookup(String inetHost, Promise<T> promise, Callable<T> lookup) {
        pending.add(promise);
        if (closed) {
            // Checked after the add, so that a concurrent close() can't miss the promise.
            pending.remove(promise);
            failClosed(promise);
            return;
        }
        if (!needsLookup(inetHost)) {
            completion(promise, lookup).run();
            pending.remove(promise);
            return;
        }
        promise.addListener(future -> pending.remove(promise));
        try {
            lookupExecutor.execute(() -> {
                if (promise.isDone()) {
                    // Cancelled or closed while the lookup was waiting for a thread.
                    pending.remove(promise);
                    return;
                }
                Runnable completion = completion(promise, lookup);
                if (promise.isDone()) {
                    // Cancelled or closed during the lookup. Don't submit a task, it could delay the shutdown of the
                    // executor.
                    pending.remove(promise);
                    return;
                }
                complete(() -> {
                    completion.run();
                    // Don't only depend on the listener, the executor of the promise may be shut down.
                    pending.remove(promise);
                });
            });
        } catch (Throwable cause) {
            // The promise may already be done because of a concurrent close() or cancellation.
            promise.tryFailure(cause);
            pending.remove(promise);
        }
    }

    private static boolean needsLookup(String inetHost) {
        // The JDK resolves an empty host to the loopback address.
        return inetHost != null && !inetHost.isEmpty() && !NetUtil.isValidIpV4Address(inetHost) &&
                (!NetUtil.isValidIpV6Address(inetHost) || inetHost.indexOf('%') != -1);
    }

    private static <T> Runnable completion(Promise<T> promise, Callable<T> lookup) {
        try {
            T result = lookup.call();
            return () -> promise.trySuccess(result);
        } catch (Throwable cause) {
            return () -> promise.tryFailure(cause);
        }
    }

    /**
     * Completes a promise on the {@link EventExecutor}, so that its listeners are usually notified right away. If it
     * was completed by the lookup thread, {@link #close()} could miss it although its listeners were not notified yet.
     */
    private void complete(Runnable completion) {
        try {
            executor().execute(completion);
        } catch (Throwable cause) {
            // Rejected. The listeners may not be notified anymore, but at least complete the promise.
            completion.run();
        }
    }

    private static void failClosed(Promise<?> promise) {
        promise.tryFailure(new UnknownHostException("The resolver was closed"));
    }

    /**
     * Fails all pending and future resolutions. Lookups that are already running can't be interrupted, their result is
     * dropped, unless it arrives while this method is still running.
     */
    @Override
    public void close() {
        closed = true;
        for (Promise<?> promise : pending) {
            failClosed(promise);
        }
        // Don't depend on the listeners, they are not notified if the EventExecutor is already shut down.
        pending.clear();
    }
}
