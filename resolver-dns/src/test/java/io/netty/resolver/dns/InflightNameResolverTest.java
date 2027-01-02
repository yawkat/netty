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
package io.netty.resolver.dns;

import io.netty.resolver.SimpleNameResolver;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.ImmediateEventExecutor;
import io.netty.util.concurrent.Promise;
import org.junit.jupiter.api.Test;

import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import static org.assertj.core.api.Assertions.assertThat;

public class InflightNameResolverTest {

    private final TestResolver delegate1 = new TestResolver();
    private final TestResolver delegate2 = new TestResolver();
    private final TestResolver delegate3 = new TestResolver();
    private final InflightNameResolver<String> resolver1;
    private final InflightNameResolver<String> resolver2;
    private final InflightNameResolver<String> resolver3;

    public InflightNameResolverTest() {
        // The resolvers share their lookups, like in a DnsAddressResolverGroup.
        ConcurrentMap<String, InflightNameResolver.Lookup<String>> resolves = new ConcurrentHashMap<>();
        ConcurrentMap<String, InflightNameResolver.Lookup<List<String>>> resolveAlls = new ConcurrentHashMap<>();
        resolver1 = new InflightNameResolver<>(ImmediateEventExecutor.INSTANCE, delegate1, resolves, resolveAlls);
        resolver2 = new InflightNameResolver<>(ImmediateEventExecutor.INSTANCE, delegate2, resolves, resolveAlls);
        resolver3 = new InflightNameResolver<>(ImmediateEventExecutor.INSTANCE, delegate3, resolves, resolveAlls);
    }

    @Test
    public void joinedLookupIsRetriedIfOtherResolverIsClosed() {
        Future<String> first = resolver1.resolve("netty.io");
        Future<String> second = resolver2.resolve("netty.io");
        Future<String> third = resolver3.resolve("netty.io");
        assertThat(delegate2.resolves).isEmpty();

        resolver1.close();

        assertThat(first.cause()).isInstanceOf(ClosedChannelException.class);
        // The third resolver joins the new lookup of the second one.
        assertThat(delegate2.resolves).hasSize(1);
        assertThat(delegate3.resolves).isEmpty();

        resolver2.close();

        assertThat(second.cause()).isInstanceOf(ClosedChannelException.class);
        assertThat(delegate3.resolves).hasSize(1);
        delegate3.resolves.get(0).setSuccess("address");
        assertThat(third.getNow()).isEqualTo("address");
        assertThat(delegate1.resolves).hasSize(1);
        assertThat(delegate2.resolves).hasSize(1);
    }

    @Test
    public void joinedResolveAllIsRetriedIfOtherResolverIsClosed() {
        resolver1.resolveAll("netty.io");
        Future<List<String>> second = resolver2.resolveAll("netty.io");

        resolver1.close();

        assertThat(delegate2.resolveAlls).hasSize(1);
        delegate2.resolveAlls.get(0).setSuccess(Collections.singletonList("address"));
        assertThat(second.getNow()).containsExactly("address");
    }

    @Test
    public void joinedLookupIsNotRetriedIfCancelled() {
        resolver1.resolve("netty.io");
        Future<String> second = resolver2.resolve("netty.io");
        second.cancel(false);

        resolver1.close();

        assertThat(delegate2.resolves).isEmpty();
    }

    @Test
    public void joinedLookupIsNotRetriedIfOwnResolverIsClosed() {
        resolver1.resolve("netty.io");
        Future<String> second = resolver2.resolve("netty.io");

        resolver2.close();
        assertThat(second.isDone()).isFalse();
        resolver1.close();

        assertThat(second.cause()).isInstanceOf(ClosedChannelException.class);
        assertThat(delegate2.resolves).isEmpty();
    }

    @Test
    public void joinedLookupIsNotRetriedIfOtherResolverIsOpen() {
        resolver1.resolve("netty.io");
        Future<String> second = resolver2.resolve("netty.io");
        Exception failure = new Exception();

        delegate1.resolves.get(0).setFailure(failure);

        assertThat(second.cause()).isSameAs(failure);
        assertThat(delegate2.resolves).isEmpty();
    }

    @Test
    public void lookupOfClosedResolverIsNotJoined() {
        resolver1.close();
        resolver1.resolve("netty.io");

        resolver2.resolve("netty.io");

        assertThat(delegate1.resolves).hasSize(1);
        assertThat(delegate2.resolves).hasSize(1);
    }

    @Test
    public void exceptionOfRetryFailsJoinedLookup() {
        resolver1.resolve("netty.io");
        Future<String> second = resolver2.resolve("netty.io");
        delegate2.exception = new IllegalStateException();

        resolver1.close();

        assertThat(second.cause()).isSameAs(delegate2.exception);
        // The failed lookup is not in progress anymore.
        resolver3.resolve("netty.io");
        assertThat(delegate3.resolves).hasSize(1);
    }

    private static final class TestResolver extends SimpleNameResolver<String> {
        final List<Promise<String>> resolves = new ArrayList<>();
        final List<Promise<List<String>>> resolveAlls = new ArrayList<>();

        RuntimeException exception;

        TestResolver() {
            super(ImmediateEventExecutor.INSTANCE);
        }

        @Override
        public Future<String> resolve(String inetHost, Promise<String> promise) {
            if (exception != null) {
                throw exception;
            }
            return super.resolve(inetHost, promise);
        }

        @Override
        protected void doResolve(String inetHost, Promise<String> promise) {
            resolves.add(promise);
        }

        @Override
        protected void doResolveAll(String inetHost, Promise<List<String>> promise) {
            resolveAlls.add(promise);
        }

        @Override
        public void close() {
            resolves.forEach(promise -> promise.tryFailure(new ClosedChannelException()));
            resolveAlls.forEach(promise -> promise.tryFailure(new ClosedChannelException()));
        }
    }
}
