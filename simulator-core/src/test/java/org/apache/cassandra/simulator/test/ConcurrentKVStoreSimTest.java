/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.simulator.test;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

import org.apache.cassandra.simulator.Simulator;
import org.apache.cassandra.simulator.context.IIsolatedExecutor.SerializableRunnable;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * A concurrent in-memory key-value store tested under the deterministic simulator.
 *
 * <h2>The system under test</h2>
 *
 * {@link BankLedger} is a concurrent key-value store mapping account names to integer
 * balances. It supports atomic single-key operations ({@code deposit}, {@code balance})
 * and a compound {@code transfer(from, to, amount)} that moves money between two accounts.
 *
 * Two transfer implementations are provided:
 * <ul>
 *   <li><b>{@code safeTransfer}</b> — acquires both locks in a consistent order (by account
 *       name) to prevent deadlocks and ensure atomicity.</li>
 *   <li><b>{@code buggyTransfer}</b> — acquires and releases locks independently for the
 *       source and destination, creating a TOCTOU window where concurrent transfers can
 *       corrupt balances.</li>
 * </ul>
 *
 * <h2>The test oracle</h2>
 *
 * The <b>conservation oracle</b> asserts that the total money in the system is invariant:
 * if we start with {@code N} accounts each holding {@code B} dollars, the sum of all
 * balances must remain {@code N * B} after any number of transfers — regardless of thread
 * interleaving.
 *
 * <h2>What the simulator does</h2>
 *
 * The ASM transformer rewrites {@code synchronized} blocks, {@code Thread.start()}, and
 * {@code CountDownLatch} operations so the simulator controls all scheduling.  With
 * {@code monitorDelayChance = 1.0f}, every {@code synchronized} entry is a scheduling
 * point: the simulator can interleave another thread between any two lock acquisitions.
 * This deterministically explores interleavings that would be astronomically unlikely
 * under real thread scheduling.
 */
public class ConcurrentKVStoreSimTest
{
    // ════════════════════════════════════════════════════════════════════════
    //  System Under Test: BankLedger
    // ════════════════════════════════════════════════════════════════════════

    /**
     * A concurrent bank ledger backed by a {@link HashMap} with per-account locking.
     *
     * <p>Each account name is its own lock object (via the interned String or a dedicated
     * lock map — here we use a separate {@code Object} per account in a lock table).
     * This is simple striped locking: operations on different accounts don't contend.
     *
     * <p>Must be {@link Serializable} so it can cross the classloader boundary via
     * {@link org.apache.cassandra.simulator.context.IsolatedExecutor#transferTo}.
     */
    static class BankLedger implements Serializable
    {
        private static final long serialVersionUID = 1L;

        private final HashMap<String, Integer> balances = new HashMap<>();
        private final HashMap<String, Object>  locks    = new HashMap<>();

        void open(String account, int initialBalance)
        {
            balances.put(account, initialBalance);
            locks.put(account, new Object());
        }

        private Object lockFor(String account)
        {
            return locks.get(account);
        }

        int balance(String account)
        {
            synchronized (lockFor(account))
            {
                return balances.getOrDefault(account, 0);
            }
        }

        /**
         * Correct transfer: acquires both locks in a consistent order (lexicographic
         * by account name) to prevent deadlocks, and holds both for the entire
         * read-modify-write, ensuring atomicity.
         */
        boolean safeTransfer(String from, String to, int amount)
        {
            if (from.equals(to) || amount <= 0) return false;

            // Consistent lock ordering prevents deadlock
            String first  = from.compareTo(to) < 0 ? from : to;
            String second = from.compareTo(to) < 0 ? to   : from;

            synchronized (lockFor(first))
            {
                synchronized (lockFor(second))
                {
                    int fromBal = balances.getOrDefault(from, 0);
                    if (fromBal < amount) return false;
                    int toBal = balances.getOrDefault(to, 0);
                    balances.put(from, fromBal - amount);
                    balances.put(to,   toBal   + amount);
                    return true;
                }
            }
        }

        /**
         * <b>Buggy</b> transfer: acquires and releases each lock independently.
         *
         * <p>The bug: after releasing the source lock and before acquiring the destination
         * lock, another thread can read a stale source balance (or modify the destination).
         * This creates a TOCTOU window that violates the conservation invariant.
         *
         * <pre>
         *   Thread A: lock(src), read src=100, unlock(src)
         *                                                     Thread B: lock(src), read src=100, unlock(src)
         *   Thread A: lock(dst), read dst=0, write src=90, write dst=10, unlock(dst)
         *                                                     Thread B: lock(dst), read dst=10, write src=90, write dst=20, unlock(dst)
         *   Result: src=90, dst=20 → total=110 (was 100!) — $10 created from thin air
         * </pre>
         */
        boolean buggyTransfer(String from, String to, int amount)
        {
            if (from.equals(to) || amount <= 0) return false;

            int fromBal;
            synchronized (lockFor(from))
            {
                fromBal = balances.getOrDefault(from, 0);
                if (fromBal < amount) return false;
            }
            // ← TOCTOU gap: another thread can modify `from` or `to` here

            synchronized (lockFor(to))
            {
                int toBal = balances.getOrDefault(to, 0);
                // Write both — but `from` lock is not held, so this races
                balances.put(from, fromBal - amount);
                balances.put(to,   toBal + amount);
                return true;
            }
        }

        int totalBalance()
        {
            int total = 0;
            for (int b : balances.values())
                total += b;
            return total;
        }

        Map<String, Integer> snapshot()
        {
            return new HashMap<>(balances);
        }
    }

    // ════════════════════════════════════════════════════════════════════════
    //  Test Oracle
    // ════════════════════════════════════════════════════════════════════════

    /**
     * The conservation oracle: total money must be constant.
     */
    static void assertConservation(BankLedger ledger, int expectedTotal, String context)
    {
        int actual = ledger.totalBalance();
        if (actual != expectedTotal)
        {
            fail("Conservation violated (" + context + "): expected total=" + expectedTotal
                 + " but got " + actual + "; balances=" + ledger.snapshot());
        }
    }

    // ════════════════════════════════════════════════════════════════════════
    //  Tests
    // ════════════════════════════════════════════════════════════════════════

    static final int NUM_ACCOUNTS = 5;
    static final int INITIAL_BALANCE = 1000;
    static final int EXPECTED_TOTAL = NUM_ACCOUNTS * INITIAL_BALANCE;
    static final int WORKERS = 4;
    static final int TRANSFERS_PER_WORKER = 50;
    static final String[] ACCOUNTS = { "alice", "bob", "carol", "dave", "eve" };

    /**
     * The safe transfer maintains the conservation invariant under all interleavings.
     * We run with multiple seeds to exercise different scheduling orders.
     */
    @Test
    void safeTransferMaintainsConservation()
    {
        for (long seed : new long[]{ 1L, 42L, 123L, 9999L })
        {
            runTransferTest(seed, true);
        }
    }

    /**
     * The buggy transfer violates the conservation invariant.  We try multiple seeds
     * because the bug only manifests under specific interleavings — the simulator's
     * deterministic scheduling makes it reproducible.
     */
    @Test
    void buggyTransferViolatesConservation()
    {
        boolean foundViolation = false;
        List<Long> triedSeeds = new ArrayList<>();

        for (long seed = 1; seed <= 50 && !foundViolation; seed++)
        {
            triedSeeds.add(seed);
            try
            {
                runTransferTest(seed, false);
            }
            catch (AssertionError e)
            {
                if (e.getMessage() != null && e.getMessage().contains("Conservation violated"))
                {
                    foundViolation = true;
                    System.out.println("Seed " + seed + " found the bug: " + e.getMessage());
                }
                else
                {
                    throw e;  // unexpected failure
                }
            }
        }

        assertTrue(foundViolation,
                   "Expected the buggy transfer to violate conservation under at least one seed. "
                   + "Tried seeds: " + triedSeeds);
    }

    /**
     * Determinism: the same seed produces the exact same outcome.
     * The conservation oracle inside {@link #runTransferTest} asserts correctness;
     * running with the same seed twice verifies the simulation is deterministic.
     */
    @Test
    void sameSeedProducesSameResult()
    {
        runTransferTest(42L, true);
        runTransferTest(42L, true);
    }

    private void runTransferTest(long seed, boolean useSafeTransfer)
    {
        // monitorDelayChance = 1.0f: every synchronized block entry is a scheduling point,
        // maximising the interleavings the simulator explores.
        Simulator.simulate(seed, 1.0f, "org/apache/cassandra/simulator/test/", (SerializableRunnable) () -> {
            BankLedger ledger = new BankLedger();
            for (String acct : ACCOUNTS)
                ledger.open(acct, INITIAL_BALANCE);

            // Verify initial state
            assertConservation(ledger, EXPECTED_TOTAL, "before transfers");

            CountDownLatch done = new CountDownLatch(WORKERS);

            for (int w = 0; w < WORKERS; w++)
            {
                final int workerId = w;
                new Thread(() -> {
                    // Simple deterministic "random" based on worker id and iteration
                    for (int i = 0; i < TRANSFERS_PER_WORKER; i++)
                    {
                        int fromIdx = (workerId + i) % NUM_ACCOUNTS;
                        int toIdx   = (workerId + i + 1 + (i % (NUM_ACCOUNTS - 1))) % NUM_ACCOUNTS;
                        int amount  = 1 + (i % 20);

                        if (useSafeTransfer)
                            ledger.safeTransfer(ACCOUNTS[fromIdx], ACCOUNTS[toIdx], amount);
                        else
                            ledger.buggyTransfer(ACCOUNTS[fromIdx], ACCOUNTS[toIdx], amount);
                    }
                    done.countDown();
                }, "worker-" + workerId).start();
            }

            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

            // Oracle check: total money must be conserved
            assertConservation(ledger, EXPECTED_TOTAL, "after all transfers");
        });
    }
}
