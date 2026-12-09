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

package accord.verify;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;

import accord.verify.StrictSerializabilityVerifier.Register;
import accord.verify.StrictSerializabilityVerifier.Step;
import accord.verify.StrictSerializabilityVerifier.UnknownStepHolder;
import accord.verify.StrictSerializabilityVerifier.UnknownStepPredecessor;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

public class StrictSerializabilityVerifierTest
{
    private static final int[][] SEQUENCES = new int[][] { null, new int[]{ }, new int[] { 1 }, new int[] { 1, 2 }, new int[] { 1, 2, 3 } };

    static class History
    {
        final int keys;
        int overlap, nextAt;
        List<Observation> observations = new ArrayList<>();

        History(int keys)
        {
            this.keys = keys;
        }

        History w(int writeKey, int writeSeq)
        {
            return rw(writeKey, writeSeq, (int[])null);
        }

        History ws(int ... writes)
        {
            return rw(writes, (int[])null);
        }

        History rw(int writeKey, int writeSeq, int ... reads)
        {
            int[] writes;
            if (writeKey < 0)
            {
                writes = new int[0];
            }
            else
            {
                writes = new int[writeKey + 1];
                Arrays.fill(writes, -1);
                writes[writeKey] = writeSeq;
            }
            return rw(writes, reads);
        }

        History rw(int[] writes, int ... reads)
        {
            int start = overlap > 0 ? this.overlap : ++nextAt;
            int end = ++nextAt;
            observations.add(new Observation(writes, reads, start, end));
            return this;
        }

        History overlap()
        {
            overlap = ++nextAt;
            return this;
        }

        History deoverlap()
        {
            overlap = 0;
            return this;
        }

        History r(int ... reads)
        {
            return rw(-1, -1, reads);
        }

        void assertNoViolation()
        {
            run(Runnable::run);
        }

        void assertViolation()
        {
            run(runnable -> assertThrows(HistoryViolation.class, runnable::run));
        }

        private void run(Consumer<Runnable> onLast)
        {
            StrictSerializabilityVerifier verifier = new StrictSerializabilityVerifier("", keys);
            for (int i = 0 ; i < observations.size() ; ++i)
            {
                Observation observation = observations.get(i);
                verifier.begin();
                if (observation.reads != null)
                {
                    for (int key = 0 ; key < observation.reads.length ; ++key)
                    {
                        if (observation.reads[key] >= 0)
                            verifier.witnessRead(key, SEQUENCES[observation.reads[key] + 1]);
                    }
                }
                for (int j = 0 ; j < observation.writes.length ; ++j)
                {
                    if (observation.writes[j] >= 0)
                        verifier.witnessWrite(j, observation.writes[j]);
                }

                if (i == observations.size() - 1) onLast.accept(() -> verifier.apply("", observation.start, observation.end));
                else verifier.apply("", observation.start, observation.end);
            }
        }
    }

    static class Observation
    {
        final int[] writes;
        final int[] reads;
        final int start, end;

        Observation(int[] writes, int[] reads, int start, int end)
        {
            this.writes = writes;
            this.reads = reads;
            this.start = start;
            this.end = end;
        }
    }

    @Test
    public void lostRead()
    {
        new History(1).r(1).r(0).assertViolation();
        new History(1).r(2).r(1).assertViolation();
        new History(2).r(1, 2).r(2, 1).assertViolation();
    }

    @Test
    public void lostWrite()
    {
        new History(1).w(0, 1).r(0).assertViolation();
        new History(1).rw(0, 1, 0).r(0).assertViolation();
    }

    @Test
    public void readBeforeWrite()
    {
        new History(1).r(1).rw(0, 1, 0).assertViolation();
        new History(1).r(1).w(0, 1).assertViolation();
    }

    @Test
    public void readCycle()
    {
        new History(2).overlap().r(0, 1).r(1, 0).assertViolation();
        new History(3).overlap().r(1, 0, -1).r(-1, 1, 0).r(0, -1, 1).assertViolation();
        new History(4).overlap().r(1, 0, -1, -1).r(-1, 1, 0, -1).r(-1, -1, 1, 0).r(0, -1, -1, 1).assertViolation();
    }

    @Test
    public void readWriteCycle()
    {
        new History(2).overlap().rw(0, 1, -1, 0).rw(1, 1, 1, -1).assertNoViolation();
        new History(2).overlap().rw(0, 1, -1, 1).rw(1, 1, 0, -1).assertNoViolation();
        new History(2).overlap().rw(0, 1, -1, 0).rw(1, 1, 0, -1).assertViolation();
        new History(2).overlap().rw(0, 1, -1, 0).w(1, 1).r(0, 1).assertViolation();
    }

    @Test
    public void simpleWrite()
    {
        new History(1).r(0).w(0, 1).r(1).assertNoViolation();
        new History(1).rw(0, 1, 0).r(1).assertNoViolation();
    }

    @Test
    public void blindWrites()
    {
        new History(2).ws(1, 1).r(1, -1).ws(-1, 2).assertNoViolation();
        new History(2).ws(1, 1).ws(-1, 2).assertNoViolation();
        new History(2).ws(1, 1).ws(2, 2).r(2).assertNoViolation();
        new History(2).ws(1, 1).ws(2, 2).r(2).r(1).assertViolation();
        new History(2).ws(1, 1).overlap().ws(2, 2).r(2).r(1).deoverlap().r(2).assertNoViolation();
        new History(2).ws(1, 1).ws(2, 2).r(1).assertViolation();
    }

    @Test
    public void blindWritesWithFewReads()
    {
        // serial history on three keys: blind writes to keys 0 and 1 together, or to key 2, sometimes after a read of one key
        int keys = 3;
        Random random = new Random(1);
        List<List<Integer>> sequences = new ArrayList<>();
        for (int key = 0 ; key < keys ; ++key)
            sequences.add(new ArrayList<>());
        StrictSerializabilityVerifier verifier = new StrictSerializabilityVerifier("", keys);
        for (int id = 0 ; id < 100 ; ++id)
        {
            verifier.begin();
            if (random.nextDouble() < 0.14)
            {
                int key = random.nextInt(keys);
                verifier.witnessRead(key, sequences.get(key).stream().mapToInt(Integer::intValue).toArray());
            }
            int[] writes = random.nextInt(4) == 0 ? new int[]{ 2 } : new int[]{ 0, 1 };
            for (int key : writes)
            {
                verifier.witnessWrite(key, id);
                sequences.get(key).add(id);
            }
            verifier.apply(id, 2 * id, 2 * id + 1);
        }

        // every link to a step is the one its successor tracks for that step
        for (Register register : verifier.registers)
        {
            List<Step> steps = new ArrayList<>();
            for (Step step : register.steps)
            {
                if (step != null)
                    steps.add(step);
            }
            steps.add(register.futureWrites);
            for (UnknownStepHolder holder : register.futureWrites.byWriteValue.values())
                steps.add(holder.step);
            for (Step step : steps)
            {
                step.forEach(linked -> {
                    if (linked instanceof UnknownStepPredecessor)
                    {
                        Map<Step, UnknownStepPredecessor> tracked = linked.ofStep.unknownStepPredecessors;
                        assertSame(linked, tracked == null ? null : tracked.get(step));
                    }
                    else
                    {
                        assertSame(linked, linked.ofStep.maxPredecessors[linked.predecessorKey]);
                    }
                });
            }
        }
    }

    @Test
    public void manyBlindWritesShownByOneRead()
    {
        StrictSerializabilityVerifier verifier = new StrictSerializabilityVerifier("", 2);
        int writes = 100;
        int[] sequence = new int[writes];
        for (int id = 1 ; id <= writes ; ++id)
        {
            verifier.begin();
            verifier.witnessWrite(0, id);
            verifier.witnessWrite(1, id);
            verifier.apply(id, 2 * id, 2 * id + 1);
            sequence[id - 1] = id;
        }
        verifier.begin();
        verifier.witnessRead(0, sequence);
        verifier.apply(writes + 1, 2 * writes + 2, 2 * writes + 3);
    }

    @Test
    public void blindWritesOfManyKeysInOneOperation()
    {
        int keys = 13;
        assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
            StrictSerializabilityVerifier verifier = new StrictSerializabilityVerifier("", keys);
            verifier.begin();
            for (int key = 0 ; key < keys ; ++key)
                verifier.witnessWrite(key, 1);
            verifier.apply(1, 1, 2);
        });
    }

    @Test
    public void readOfBlindWritesOfManyKeys()
    {
        // 200 operations each blind write 9 keys, then one reads them on key 0 and writes all 9 keys
        int keys = 9, writes = 200;
        assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
            StrictSerializabilityVerifier verifier = new StrictSerializabilityVerifier("", keys);
            int[] sequence = new int[writes];
            for (int id = 1 ; id <= writes ; ++id)
            {
                verifier.begin();
                for (int key = 0 ; key < keys ; ++key)
                    verifier.witnessWrite(key, id);
                verifier.apply(id, 2 * id, 2 * id + 1);
                sequence[id - 1] = id;
            }
            verifier.begin();
            verifier.witnessRead(0, sequence);
            for (int key = 0 ; key < keys ; ++key)
                verifier.witnessWrite(key, writes + 1);
            verifier.apply(writes + 1, 2 * writes + 2, 2 * writes + 3);
        });
    }

    @Test
    public void lateWriteBeforeLongChain() throws Throwable
    {
        // writes 2..5000 each read all earlier ones and are in flight together; write 1, applied last, precedes them all
        int writes = 5000;
        Throwable[] failure = new Throwable[1];
        Thread thread = new Thread(null, () -> {
            try
            {
                StrictSerializabilityVerifier verifier = new StrictSerializabilityVerifier("", 1);
                for (int id = 2 ; id <= writes ; ++id)
                {
                    int[] sequence = new int[id - 1];
                    for (int i = 0 ; i < sequence.length ; ++i)
                        sequence[i] = i + 1;
                    verifier.begin();
                    verifier.witnessRead(0, sequence);
                    verifier.witnessWrite(0, id);
                    verifier.apply(id, 10, 100000 + id);
                }
                verifier.begin();
                verifier.witnessRead(0, new int[0]);
                verifier.witnessWrite(0, 1);
                verifier.apply(1, 50000, 100000 + writes + 1);
            }
            catch (Throwable t)
            {
                failure[0] = t;
            }
        }, "lateWriteBeforeLongChain", 256 << 10);
        thread.start();
        thread.join();
        if (failure[0] != null)
            throw failure[0];
    }

    @Test
    public void blindWritesInOppositeOrders()
    {
        // writes 1 and 2 each write keys 0 and 1, and are read in opposite orders on the two keys; write 13 queues
        // another link at the step index of the one that shows it
        assertThrows(HistoryViolation.class, () -> fromLog("Witness(start=4, end=9)\n" +
                                                           "\twrite(pk=0, id=1, success=true)\n" +
                                                           "\twrite(pk=1, id=1, success=true)\n" +
                                                           "Witness(start=8, end=10)\n" +
                                                           "\twrite(pk=0, id=2, success=true)\n" +
                                                           "\twrite(pk=1, id=2, success=true)\n" +
                                                           "Witness(start=12, end=14)\n" +
                                                           "\tread(pk=1, id=3, count=2, seq=[2, 1])\n" +
                                                           "\twrite(pk=0, id=3, success=true)\n" +
                                                           "\twrite(pk=1, id=3, success=true)\n" +
                                                           "Witness(start=16, end=18)\n" +
                                                           "\tread(pk=2, id=4, count=0, seq=[])\n" +
                                                           "\twrite(pk=0, id=4, success=true)\n" +
                                                           "\twrite(pk=1, id=4, success=true)\n" +
                                                           "Witness(start=52, end=73)\n" +
                                                           "\tread(pk=2, id=13, count=2, seq=[6, 9])\n" +
                                                           "\twrite(pk=2, id=13, success=true)\n" +
                                                           "Witness(start=156, end=163)\n" +
                                                           "\tread(pk=0, id=39, count=4, seq=[1, 2, 3, 4])\n" +
                                                           "\twrite(pk=0, id=39, success=true)\n" +
                                                           "\twrite(pk=1, id=39, success=true)"));
    }

    @Test
    public void blindWriteInCycleWithItsReader()
    {
        // write 5 reads key 1 = [1] and writes key 2; write 6 reads key 2 without 5, and writes key 1 after [1] without 5 seeing it
        assertThrows(HistoryViolation.class, () -> fromLog("Witness(start=20, end=40)\n" +
                                                           "\tread(pk=1, id=5, count=1, seq=[1])\n" +
                                                           "\twrite(pk=2, id=5, success=true)\n" +
                                                           "Witness(start=24, end=43)\n" +
                                                           "\tread(pk=2, id=6, count=0, seq=[])\n" +
                                                           "\tread(pk=1, id=6, count=1, seq=[1])\n" +
                                                           "\twrite(pk=0, id=6, success=true)\n" +
                                                           "\twrite(pk=1, id=6, success=true)"));
    }

    @Test
    public void readMissesValuesOfEarlierRead()
    {
        // read 4 starts after operation 3 ends, but does not see the value operation 3 read
        assertThrows(HistoryViolation.class, () -> fromLog("Witness(start=12, end=13)\n" +
                                                           "\tread(pk=0, id=3, count=1, seq=[0])\n" +
                                                           "\tread(pk=1, id=3, count=1, seq=[0])\n" +
                                                           "\twrite(pk=0, id=3, success=true)\n" +
                                                           "\twrite(pk=1, id=3, success=true)\n" +
                                                           "Witness(start=16, end=17)\n" +
                                                           "\tread(pk=0, id=4, count=0, seq=[])"));
    }

    @Test
    public void readMissesBlindWritesOfEarlierRead()
    {
        // read 9 starts after read 8 ends, but does not see blind writes 5 and 6 that read 8 saw
        assertThrows(HistoryViolation.class, () -> fromLog("Witness(start=32, end=33)\n" +
                                                           "\tread(pk=1, id=8, count=6, seq=[1, 2, 4, 5, 6, 7])\n" +
                                                           "Witness(start=24, end=53)\n" +
                                                           "\tread(pk=2, id=6, count=0, seq=[])\n" +
                                                           "\twrite(pk=1, id=6, success=true)\n" +
                                                           "Witness(start=20, end=55)\n" +
                                                           "\twrite(pk=0, id=5, success=true)\n" +
                                                           "\twrite(pk=1, id=5, success=true)\n" +
                                                           "Witness(start=36, end=75)\n" +
                                                           "\tread(pk=2, id=9, count=0, seq=[])\n" +
                                                           "\tread(pk=1, id=9, count=3, seq=[1, 2, 4])"));
    }

    private void fromLog(String log)
    {
        class Read
        {
            final int pk, id, count;
            final int[] seq;

            Read(int pk, int id, int count, int[] seq)
            {
                this.pk = pk;
                this.id = id;
                this.count = count;
                this.seq = seq;
            }
        }
        class Write
        {
            final int pk, id;
            final boolean success;

            Write(int pk, int id, boolean success)
            {
                this.pk = pk;
                this.id = id;
                this.success = success;
            }
        }
        class Witness
        {
            final int start, end;
            final List<Object> actions = new ArrayList<>();

            Witness(int start, int end)
            {
                this.start = start;
                this.end = end;
            }

            public void read(int pk, int id, int count, int[] seq)
            {
                actions.add(new Read(pk, id, count, seq));
            }

            public void write(int pk, int id, boolean success)
            {
                actions.add(new Write(pk, id, success));
            }

            public void process(StrictSerializabilityVerifier verifier)
            {
                verifier.begin();
                for (Object a : actions)
                {
                    if (a instanceof Read)
                    {
                        Read read = (Read) a;
                        verifier.witnessRead(read.pk, read.seq);
                    }
                    else
                    {
                        Write write = (Write) a;
                        if (write.success)
                            verifier.witnessWrite(write.pk, write.id);
                    }
                }
                verifier.apply("", start, end);
            }
        }
        List<Witness> witnesses = new ArrayList<>();
        Witness current = null;
        for (String line : log.split("\n"))
        {
            if (line.startsWith("Witness"))
            {
                if (current != null)
                    witnesses.add(current);
                Matcher matcher = Pattern.compile("Witness\\(start=(.+), end=(.+)\\)").matcher(line);
                if (!matcher.find()) throw new AssertionError("Unable to match start/end of " + line);
                current = new Witness(Integer.parseInt(matcher.group(1)), Integer.parseInt(matcher.group(2)));
            }
            else if (line.startsWith("\tread"))
            {
                Matcher matcher = Pattern.compile("\tread\\(pk=(.+), id=(.+), count=(.+), seq=\\[(.*)\\]\\)").matcher(line);
                if (!matcher.find()) throw new AssertionError("Unable to match read of " + line);
                int pk = Integer.parseInt(matcher.group(1));
                int id = Integer.parseInt(matcher.group(2));
                int count = Integer.parseInt(matcher.group(3));
                String seqStr = matcher.group(4);
                int[] seq = seqStr.isEmpty() ? new int[0] : Stream.of(seqStr.split(",")).map(String::trim).mapToInt(Integer::parseInt).toArray();
                current.read(pk, id, count, seq);
            }
            else if (line.startsWith("\twrite"))
            {
                Matcher matcher = Pattern.compile("\twrite\\(pk=(.+), id=(.+), success=(.+)\\)").matcher(line);
                if (!matcher.find()) throw new AssertionError("Unable to match write of " + line);
                int pk = Integer.parseInt(matcher.group(1));
                int id = Integer.parseInt(matcher.group(2));
                boolean success = Boolean.parseBoolean(matcher.group(3));
                current.write(pk, id, success);
            }
            else
            {
                throw new IllegalArgumentException("Unknown line: " + line);
            }
        }

        if (current != null)
            witnesses.add(current);

        StrictSerializabilityVerifier validator = new StrictSerializabilityVerifier("", 3);
        for (Witness w : witnesses)
            w.process(validator);
    }

    @Test
    public void seenBehavior()
    {
        fromLog("Witness(start=4, end=7)\n" +
                "\tread(pk=0, id=2, count=0, seq=[])\n" +
                "\twrite(pk=0, id=2, success=true)\n" +
                "Witness(start=3, end=8)\n" +
                "\tread(pk=2, id=0, count=0, seq=[])\n" +
                "\twrite(pk=2, id=0, success=true)\n" +
                "\twrite(pk=1, id=0, success=true)\n" +
                "Witness(start=5, end=9)\n" +
                "\tread(pk=0, id=3, count=1, seq=[2])\n" +
                "\twrite(pk=0, id=3, success=true)\n" +
                "Witness(start=2, end=10)\n" +
                "\twrite(pk=2, id=1, success=true)\n" +
                "\twrite(pk=1, id=1, success=true)\n" +
                "Witness(start=6, end=11)\n" +
                "\tread(pk=0, id=4, count=2, seq=[2, 3])\n" +
                "\twrite(pk=0, id=4, success=true)\n" +
                "Witness(start=12, end=14)\n" +
                "\twrite(pk=0, id=5, success=true)\n" +
                "Witness(start=13, end=16)\n" +
                "\tread(pk=1, id=6, count=2, seq=[0, 1])\n" +
                "\twrite(pk=1, id=6, success=true)\n" +
                "\twrite(pk=2, id=6, success=true)\n" +
                "Witness(start=15, end=18)\n" +
                "\tread(pk=0, id=7, count=4, seq=[2, 3, 4, 5])\n" +
                "\twrite(pk=0, id=7, success=true)\n" +
                "Witness(start=17, end=20)\n" +
                "\tread(pk=1, id=8, count=3, seq=[0, 1, 6])\n" +
                "\twrite(pk=1, id=8, success=true)\n" +
                "\twrite(pk=2, id=8, success=true)\n");
    }
}
