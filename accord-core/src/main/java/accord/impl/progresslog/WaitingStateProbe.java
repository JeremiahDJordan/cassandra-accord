package accord.impl.progresslog;

import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

import accord.api.ProgressLog.BlockedUntil;
import accord.primitives.TxnId;

public class WaitingStateProbe
{
    private static class Entry { String label; long since, first; int questions; }
    private static class Times { long count, sum, max; int over10, over100, over1000; }

    private static final ConcurrentHashMap<String, Entry> OPEN = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, Times> TIMES = new ConcurrentHashMap<>();

    private static void record(String label, long nanos)
    {
        TIMES.compute(label, (k, t) -> {
            if (t == null) t = new Times();
            long micros = nanos / 1000;
            t.count++;
            t.sum += micros;
            t.max = Math.max(t.max, micros);
            if (micros >= 10_000) t.over10++;
            if (micros >= 100_000) t.over100++;
            if (micros >= 1_000_000) t.over1000++;
            return t;
        });
    }

    static void state(int store, TxnId txnId, Progress progress, BlockedUntil querying, boolean retry)
    {
        if (txnId.isSyncPoint())
            return;
        String key = store + "/" + txnId;
        long now = System.nanoTime();
        Entry e = OPEN.get(key);
        if (e != null)
            record(e.label, now - e.since);
        if (progress == Progress.NoneExpected)
        {
            if (e != null)
            {
                OPEN.remove(key);
                record("TOTAL", now - e.first);
                record("TOTAL with " + Math.min(e.questions, 6) + " questions", now - e.first);
            }
            return;
        }
        if (e == null)
        {
            e = new Entry();
            e.first = now;
            OPEN.put(key, e);
        }
        e.since = now;
        e.label = progress + (retry ? " retry " : " ") + querying;
    }

    static void label(int store, TxnId txnId, String label)
    {
        Entry e = OPEN.get(store + "/" + txnId);
        if (e != null)
        {
            e.label = label;
            e.questions++;
        }
    }

    public static String reasons()
    {
        TreeMap<String, String> out = new TreeMap<>();
        TIMES.forEach((k, t) -> out.put(k, t.count + "x avg " + t.sum / Math.max(1, t.count) + "us max " + t.max / 1000 + "ms sum " + t.sum / 1000 + "ms >10ms " + t.over10 + " >100ms " + t.over100 + " >1s " + t.over1000));
        return WaitingState.PROBE + " TIMES " + out;
    }
}
