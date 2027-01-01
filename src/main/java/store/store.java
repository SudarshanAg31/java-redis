package store;
import java.io.OutputStream;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import store.store.ListLock;
import store.store.StreamEntry;
import store.store.StreamId;
import store.store.Waiter;
import store.store.XaddError;
public class store {

    private static StreamId resolveId(String strid, Stream stream) {
        if(strid.startsWith("*")){
            return autoGenerateId(stream);
        }
        if(strid.endsWith("-*")){
            String timeStr=strid.substring(0,strid.length()-2);
            long time;
            try {
                time=Long.parseLong(timeStr);
            }
            catch (NumberFormatException e) {
            throw new XaddError("ERR Invalid stream ID specified as stream command argument");
            }
            long seq;
            if(stream.entries.isEmpty()){
                seq=(time==0)?1:0;
            } 
            else{
                StreamId last=stream.entries.get(stream.entries.size()-1).id;
                if(time<last.time){
                    // Can't go backwards
                    throw new XaddError("ERR The ID specified in XADD is equal or smaller than the target stream top item");
                }
                else if(time==last.time){
                    // Same time — increment seq
                    seq=last.seq+1;
                }
                else{
                    // New time > last time
                    seq=(time==0)?1:0;
                }
            }
            return new StreamId(time, seq);
        }
        // Explicit Id
        try {
            return StreamId.parse(strid);
        } 
        
        catch (IllegalArgumentException e) {
            throw new XaddError("ERR Invalid stream ID specified as stream command argument");
        }
    }

    private static StreamId autoGenerateId(Stream stream) {
        long now=System.currentTimeMillis();
        if(stream.entries.isEmpty()){
            return new StreamId(now, 0);
        }
        StreamId last=stream.entries.get(stream.entries.size()-1).id;
        if(now>last.time){
            return new StreamId(now, 0);
        }
        if(now== last.time){
            return new StreamId(now, last.seq+1);
        }
        // now < last.time (clock skew)
        // use last.time, increment seq
        if(last.seq==Long.MAX_VALUE){
            return new StreamId(last.time+1, 0);
        }
        return new StreamId(last.time, last.seq+1);
    }
    public static class Entry{
        public final String value;
        public final long expiryTime;
        public Entry(String value,long expiryTime) {
            this.value = value;
            this.expiryTime = expiryTime;
        }
        public boolean isExpired(){
            return expiryTime>0 && System.currentTimeMillis()>expiryTime;
        }
    }
    
    static class Waiter {
        final long deadline;
        Waiter(long deadline) { this.deadline = deadline; }
    }
    
    private static final Object globalNotifyLock = new Object();
    // XADD signal ke liye
    private static void signalXread() {
        synchronized (globalNotifyLock) {
            globalNotifyLock.notifyAll();
        }
    }
    public static class ListLock {
        final ReentrantLock lock = new ReentrantLock();
        //Reentrant ka matlab hai same thread already lock hold kar raha hai, toh woh dobara bhi wahi lock acquire kar sakta hai.
        // lock.lock(); // Hold count = 1
        // lock.lock(); // Hold count = 2
        // lock.unlock(); // Hold count = 1
        // lock.unlock(); // Hold count = 0
        //Isliye ek hi thread same lock ko multiple times acquire kar sakta hai. Har acquisition ka corresponding unlock hona chahiye.
        final Condition condition = lock.newCondition();
        //Maan le consumer thread orders stream check karta hai, lekin koi new entry nahi hai.
        //Ab consumer baar-baar check nahi karna chahta. Woh so jana chahta hai aur new entry aane par wake up hona chahta hai.
        // await()  → Thread ko wait karata hai 😴
        // signal() → Waiting thread ko wake karta hai ⚡
        final Deque<Waiter> waiters = new ArrayDeque<>();//FIFO queue — kaun kaun wait kar raha hai, order me
    }
    
    public static class StreamEntry{
        public final StreamId id ;
        public final List<String> fields;
        public StreamEntry(StreamId id,List<String>fields){
            this.id=id;
            this.fields=fields;
        }
    }

    public static class Stream{
        public final List<StreamEntry> entries = new ArrayList<>();
    }
    
    public static class StreamId implements Comparable<StreamId>{
        public final long time;
        public final long seq;
        public StreamId(long time,long seq){
            this.time=time;
            this.seq=seq;
        }

        public static StreamId parse(String s) {
            int dash=s.indexOf('-');
            if(dash==-1){
                throw new IllegalArgumentException("Invalid ID format: " +s);
            }
            long time=Long.parseLong(s.substring(0,dash));
            long seq=Long.parseLong(s.substring(dash+1));
            return new StreamId(time,seq);
        }
        @Override
        public int compareTo(StreamId o) {
            int c=Long.compare(this.time,o.time);
            if(c!=0)return c;
            return Long.compare(this.seq, o.seq);
        }
        @Override 
        public String toString(){
            return time+"-"+seq;
        }
    }
    
    public static class XaddError extends RuntimeException {
    public XaddError(String message) { super(message); }
    }
    // store.java — BLPOP support
    //ConcurrentHashMap: is thread safe 
    public static final ConcurrentHashMap<String ,Stream>streams=new ConcurrentHashMap<>();
    public static final ConcurrentHashMap<String, ListLock> blpopLocks = new ConcurrentHashMap<>();
    public static final ConcurrentHashMap<String, Entry> data = new ConcurrentHashMap<>();
    public static final ConcurrentHashMap<String, List<String>> lists = new ConcurrentHashMap<>();
    public static final ConcurrentHashMap<String,Long>keyVersions=new ConcurrentHashMap<>();
    public static final ConcurrentHashMap<String,Set<String>> channelSubscribers = new ConcurrentHashMap<>();
    public static final ConcurrentHashMap<String, OutputStream> clientStreams = new ConcurrentHashMap<>();
    public static final ConcurrentHashMap<String, ConcurrentHashMap<String, Double>> zsets = new ConcurrentHashMap<>();
        // ===== RDB config (global, static) =====
    public static String configDir =System.getProperty("user.dir");               // default
    public static String configDbfilename = "dump.rdb"; // default
    
    public static String configAppendonly = "no";
    public static String configAppenddirname = "appendonlydir";
    public static String configAppendfilename = "appendonly.aof";
    public static String configAppendfsync = "everysec";
    
    public static ListLock getBlpopLock(String key) {
        return blpopLocks.computeIfAbsent(key, k -> new ListLock());
    }
    //normal input with no expiry
    public static void set(String key, String value) {
        data.put(key, new Entry(value,0));
        bumpVersion(key);   
    }
    //set with expiry with millisecond from now
    public static void setWithExpiryMs(String key,String value,long ttlMs){
        long expiryTime=System.currentTimeMillis()+ttlMs;
        data.put(key,new Entry(value, expiryTime));
        bumpVersion(key);   
    }
    //set with expiry with second from now
    public static void setWithExpirySec(String key, String value, long ttlSec){
        long expiryTime = System.currentTimeMillis() + ttlSec * 1000L;
        data.put(key, new Entry(value, expiryTime));
        bumpVersion(key);   
    }
    
    public static int rpush(String key, List<String> values) {
        ListLock ll = getBlpopLock(key);
        ll.lock.lock();
        try {
            List<String> list = lists.computeIfAbsent(key, k -> new CopyOnWriteArrayList<>());
            list.addAll(values);
            bumpVersion(key);   
            if (!ll.waiters.isEmpty()) {
                ll.condition.signalAll();
            }
            return list.size();
        } finally {
            ll.lock.unlock();
        }
    }

    public static int lpush(String key, List<String> values) {
        ListLock ll = getBlpopLock(key);
        ll.lock.lock();
        try {
            List<String> list = lists.computeIfAbsent(key, k -> new CopyOnWriteArrayList<>());
            List<String> reversed = new ArrayList<>(values);
            Collections.reverse(reversed);
            list.addAll(0, reversed);
            bumpVersion(key);   
            if (!ll.waiters.isEmpty()) {
                ll.condition.signalAll();
            }
            return list.size();
        } finally {
            ll.lock.unlock();
        }
    }
    
    public static List<String> lrange(String key,int start,int stop){
        ListLock ll = getBlpopLock(key);
        ll.lock.lock();
        try {
            List<String> list=lists.get(key);
            if(list==null)return new ArrayList<>(); //empty 
            int len=list.size();
            // Normalize negative indexes
            if (start < 0) {
                start = len + start;
            }
            if (stop < 0) {
                stop = len + stop;
            }
            // Clamp start to 0 if still negative (out of range negative like -6 on len=5)
            if (start < 0) {
                start = 0;
            }
            if(start>=len) return new ArrayList<>();
            if(start>stop)return new ArrayList<>();
            if(stop>=len) stop=len-1;
            return new ArrayList<>(list.subList(start, stop+1));
        } finally{ 
            ll.lock.unlock();
        }
    }

    public static String[] blpop(String key, double timeoutSec) {
        ListLock ll = getBlpopLock(key);
        ll.lock.lock();
        try {
            long deadline = timeoutSec <= 0 ? 0 : System.currentTimeMillis() + (long)timeoutSec * 1000L;
            Waiter me = new Waiter(deadline);
            ll.waiters.addLast(me);

            while (true) {
                List<String> list = lists.get(key);
                if (list != null && !list.isEmpty() && ll.waiters.peekFirst() == me) {
                    ll.waiters.pollFirst();
                    String val = list.remove(0);
                    bumpVersion(key);   
                    if (!list.isEmpty() && !ll.waiters.isEmpty()) {
                        ll.condition.signalAll();
                    }
                    return new String[]{ key, val };
                }

                if (timeoutSec > 0) {
                    long remaining = deadline - System.currentTimeMillis();
                    if (remaining <= 0) {
                        ll.waiters.remove(me);
                        if (!ll.waiters.isEmpty()) ll.condition.signalAll();
                        return null;
                    }
                    ll.condition.await(remaining, TimeUnit.MILLISECONDS);
                } else {
                    ll.condition.await();
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        } finally {
            ll.lock.unlock();
        }
    }

    public static int llen(String key){
        ListLock ll = getBlpopLock(key);
        ll.lock.lock();
        try {
            List<String> list=lists.get(key);
            if(list==null){
                return 0;
            }
            return list.size();
        } 
        finally {
            ll.lock.unlock();
        }
    }
    
    public static String lpop(String key) {
        ListLock ll = getBlpopLock(key);
        ll.lock.lock();
        try {
            List<String> list = lists.get(key);
            if (list == null || list.isEmpty()) {
                return null;
            }
            bumpVersion(key);   
            return list.remove(0);
        } finally {
            ll.lock.unlock();
        }
    }
    
    public static List<String> lpop(String key, int count) {
    ListLock ll = getBlpopLock(key);
    ll.lock.lock();
    try {
        List<String> list = lists.get(key);
        if (list == null) {
            return new ArrayList<>();
        }
        int n = Math.min(list.size(), count);
        if (n == 0) {
            return new ArrayList<>();
        }
        List<String> removed = new ArrayList<>(list.subList(0, n));
        list.subList(0, n).clear();
        bumpVersion(key);   
        // Koi waiter ko signal do (agar aur elements bache)
        if (!list.isEmpty() && !ll.waiters.isEmpty()) {
            ll.condition.signalAll();
        }
        return removed;
    } finally {
        ll.lock.unlock();
    }
    }
    
    public static String get(String key) {
        Entry entry=data.get(key);
        if(entry==null){
            return null;
        }
        if(entry.isExpired()){
            data.remove(key);
            return null;
        }
        return entry.value;  
    }

    public static String type(String key){
        if(data.containsKey(key)){
            Entry e=data.get(key);
            if(e==null){
            // race — ignore, treat as missing
            }
            else if(e.isExpired()){
                data.remove(key);
            }
            else return "string";
        }
        if(lists.containsKey(key)){
            return "list";
        }
        else if(streams.contains(key)){
            return "stream";
        }
        return "none";
    } 

    public static String xadd(String key,String strid,List<String> fields){
        ListLock ll=getBlpopLock(key);
        ll.lock.lock();
        try {
            Stream stream=streams.computeIfAbsent(key,k->new Stream());
            StreamId newId=resolveId(strid,stream);
            // Rule 1: ID must be > 0-0
            if(newId.compareTo(new StreamId(0, 0))<=0){
                return "ERR The ID specified in XADD must be greater than 0-0";
            }
            // Rule 2: ID must be > last entry's ID (if any)
            if (!stream.entries.isEmpty()) {
                StreamId lastId = stream.entries.get(stream.entries.size() - 1).id;
                if (newId.compareTo(lastId) <= 0) {
                    return "ERR The ID specified in XADD is equal or smaller than the target stream top item";
                }
            }
            StreamEntry entry=new StreamEntry(newId,new ArrayList<>(fields));
            stream.entries.add(entry);
            bumpVersion(key);   
            // Signal XREAD waiters
            synchronized (globalNotifyLock) {
                globalNotifyLock.notifyAll();
            }
            return newId.toString();
        } finally {
            ll.lock.unlock();
        }
    }
    public static List<List<Object>> xrange(String key, StreamId start,StreamId end) {
        ListLock ll=getBlpopLock(key);
        ll.lock.lock();
        try {
            Stream stream=streams.get(key);
            if(stream==null){
                return new ArrayList<>();
            }
            List<List<Object>> result=new ArrayList<>();
            for(StreamEntry entry: stream.entries){
                if(entry.id.compareTo(start)>=0&& entry.id.compareTo(end)<=0){
                    //Entry in range
                    List<Object> item=new ArrayList<>();
                    item.add(entry.id.toString());
                    item.add(entry.fields);
                    result.add(item);
                }
            }
            return result;
        }
        finally{
            ll.lock.unlock();
        }
    }
    public static List<Object> xreadMulti(List<String> keys, List<StreamId> startAfters) {
        List<Object> result = new ArrayList<>();
        for (int i = 0; i < keys.size(); i++) {
            String key = keys.get(i);
            StreamId startAfter = startAfters.get(i);
            ListLock ll = getBlpopLock(key);
            ll.lock.lock();
            try {
                Stream stream = streams.get(key);
                if (startAfter == null) {
                    if (stream != null && !stream.entries.isEmpty()) {
                        startAfter = stream.entries.get(stream.entries.size() - 1).id;
                    } 
                    else {
                        startAfter = new StreamId(0, 0);
                    }
                }
                if (stream == null) {
                    continue;   // skip missing stream
                }
                
                List<Object> entries = new ArrayList<>();
                for (StreamEntry entry : stream.entries) {
                    if (entry.id.compareTo(startAfter) > 0) {
                        List<Object> item = new ArrayList<>();
                        item.add(entry.id.toString());
                        item.add(entry.fields);
                        entries.add(item);
                    }
                }
                
                if (entries.isEmpty()) {
                    continue;   // skip empty stream
                }
                
                // Wrap: [key, entries]
                List<Object> streamWrapper = new ArrayList<>();
                streamWrapper.add(key);
                streamWrapper.add(entries);
                result.add(streamWrapper);
            } finally {
                ll.lock.unlock();
            }
        }
        return result;   // Outer [stream1, stream2, ...] — empty if none
    }
    public static List<Object> xreadMultiBlocking(List<String> keys, List<StreamId> startAfters, long timeoutMs) {
        long deadline = timeoutMs == 0 ? 0 : System.currentTimeMillis() + timeoutMs;
        synchronized (globalNotifyLock) {
                // Resolve `$` sentinels once (we hold global lock, XADD will wait)
            List<StreamId> resolvedStarts = new ArrayList<>();
            for (int i = 0; i < keys.size(); i++) {
                StreamId start = startAfters.get(i);
                if (start == null) {
                    ListLock ll = getBlpopLock(keys.get(i));
                    ll.lock.lock();
                    try {
                        Stream stream = streams.get(keys.get(i));
                        start = (stream != null && !stream.entries.isEmpty())
                            ? stream.entries.get(stream.entries.size() - 1).id
                            : new StreamId(0, 0);
                    } finally {
                        ll.lock.unlock();
                    }
                }
                resolvedStarts.add(start);
            }
            while (true) {
                List<Object> result = new ArrayList<>();
                for (int i = 0; i < keys.size(); i++) {
                    String key = keys.get(i);
                    StreamId startAfter = resolvedStarts.get(i);   // ← FIX: resolvedStarts
                    ListLock ll = getBlpopLock(key);
                    ll.lock.lock();
                    try {
                        Stream stream = streams.get(key);
                        if (stream == null) continue;
                        List<Object> entries = new ArrayList<>();
                        for (StreamEntry entry : stream.entries) {
                            if (entry.id.compareTo(startAfter) > 0) {   // ← ab null nahi
                                List<Object> item = new ArrayList<>();
                                item.add(entry.id.toString());
                                item.add(entry.fields);
                                entries.add(item);
                            }
                        }
                        if (!entries.isEmpty()) {
                            List<Object> wrapper = new ArrayList<>();
                            wrapper.add(key);
                            wrapper.add(entries);
                            result.add(wrapper);
                        }
                    } finally {
                        ll.lock.unlock();
                    }
                }
                if (!result.isEmpty()) {
                    return result;
                }
                // No match — wait on global notification
                try {
                    if (timeoutMs > 0) {
                        long remaining = deadline - System.currentTimeMillis();
                        if (remaining <= 0) {
                            return List.of();   // timeout
                        }
                        globalNotifyLock.wait(remaining);
                    } else {
                        globalNotifyLock.wait();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return List.of();
                }
            }
        }
    }
    
    public static long incr(String key) {
        final long[] result=new long[1];
        data.compute(key, (k,entry)->{
            if(entry==null||entry.isExpired()){
                result[0]=1L;
                return new Entry("1", 0);
            }
            long current =Long.parseLong(entry.value);
            long next=current+1;
            result[0]=next;
            return new Entry(Long.toString(next),entry.expiryTime);
        });
        bumpVersion(key);   
        return result[0];
    }

    public static long getVersion(String key){
        return keyVersions.getOrDefault(key,0L);
    }

    public static void bumpVersion(String key){
        keyVersions.merge(key, 1L, Long::sum);
    }
    // ZADD — member add, naye members ki count return
    public static int zadd(String key, List<String> scoreMemberPairs) {
        ConcurrentHashMap<String, Double> zset = zsets.computeIfAbsent(key, k -> new ConcurrentHashMap<>());
        int added = 0;
        for (int i = 0; i < scoreMemberPairs.size(); i += 2) {
            String scoreStr = scoreMemberPairs.get(i);
            String member = scoreMemberPairs.get(i + 1);
            double score;
            try {
                score = Double.parseDouble(scoreStr);
            } catch (NumberFormatException e) {
                continue;   // invalid score — skip (aage error handling)
            }
            if (!zset.containsKey(member)) {
                added++;    // naya member
            }
            zset.put(member, score);   // add ya update
        }
        return added;
    }
}