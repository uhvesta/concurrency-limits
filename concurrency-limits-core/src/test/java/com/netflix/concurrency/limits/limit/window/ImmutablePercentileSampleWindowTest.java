/**
 * Copyright 2019 Netflix, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.netflix.concurrency.limits.limit.window;

import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;


public class ImmutablePercentileSampleWindowTest {
    private final long bigRtt = 5000;
    private final long moderateRtt = 500;
    private final long lowRtt = 10;

    @Test
    public void calculateP50() {
        SampleWindow window = new ImmutablePercentileSampleWindow(0.5, 10);
        window = window.addSample(bigRtt, 0, false);
        window = window.addSample(moderateRtt, 0, false);
        window = window.addSample(lowRtt, 0, false);
        Assert.assertEquals(moderateRtt, window.getTrackedRttNanos());
    }

    @Test
    public void droppedSampleShouldChangeTrackedRtt() {
        ImmutablePercentileSampleWindow window = new ImmutablePercentileSampleWindow(0.5, 10);
        window = window.addSample(lowRtt, 1, false);
        window = window.addSample(bigRtt, 1, true);
        window = window.addSample(bigRtt, 1, true);
        Assert.assertEquals(bigRtt, window.getTrackedRttNanos());
    }
    
    @Test
    public void p999ReturnsSlowestObservedRtt() {
        SampleWindow window = new ImmutablePercentileSampleWindow(0.999, 10);
        window = window.addSample(bigRtt, 1, false);
        window = window.addSample(moderateRtt, 1, false);
        window = window.addSample(lowRtt, 1, false);
        Assert.assertEquals(bigRtt, window.getTrackedRttNanos());
    }

    @Test
    public void rttObservationOrderDoesntAffectResultValue() {
        SampleWindow window = new ImmutablePercentileSampleWindow(0.999, 10);
        window = window.addSample(moderateRtt, 1, false);
        window = window.addSample(lowRtt, 1, false);
        window = window.addSample(bigRtt, 1, false);
        window = window.addSample(lowRtt, 1, false);
        Assert.assertEquals(bigRtt, window.getTrackedRttNanos());
    }

    @Test
    public void concurrentAddSampleDoesNotLoseMaxRtt() throws InterruptedException {
        final int threads = 4;
        final AtomicReference<SampleWindow> ref =
                new AtomicReference<>(new ImmutablePercentileSampleWindow(0.999, threads));
        final CountDownLatch start = new CountDownLatch(1);
        final CountDownLatch done = new CountDownLatch(threads);
        final List<Thread> workers = new ArrayList<>(threads);
        for (int i = 1; i <= threads; i++) {
            final long rtt = i * 100L;
            Thread t = new Thread(() -> {
                try {
                    start.await();
                    ref.updateAndGet(w -> w.addSample(rtt, 1, false));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    done.countDown();
                }
            });
            workers.add(t);
            t.start();
        }
        start.countDown();
        done.await();
        for (Thread t : workers) {
            t.join();
        }
        SampleWindow result = ref.get();
        Assert.assertEquals(threads, result.getSampleCount());
        Assert.assertEquals(threads * 100L, result.getTrackedRttNanos());
    }

    @Test
    public void addSampleDoesNotMutatePriorSnapshot() {
        SampleWindow base = new ImmutablePercentileSampleWindow(0.999, 10);
        SampleWindow branchA = base.addSample(lowRtt, 1, false);
        SampleWindow branchB = base.addSample(bigRtt, 1, false);
        Assert.assertEquals(lowRtt, branchA.getTrackedRttNanos());
        Assert.assertEquals(bigRtt, branchB.getTrackedRttNanos());
    }

    @Test
    public void singleSampleLowPercentileDoesNotThrow() {
        SampleWindow window = new ImmutablePercentileSampleWindow(0.1, 10)
                .addSample(moderateRtt, 1, false);
        Assert.assertEquals(moderateRtt, window.getTrackedRttNanos());
    }
}
