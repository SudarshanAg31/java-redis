package command;

import java.util.ArrayList;
import java.util.List;

import protocol.resp;
import store.store;

public class xreadCommand implements command {
    @Override
    public byte[] execute(List<String> args) {
        int idx = 0;
        long timeoutMs = 0;
        boolean blocking = false;

        // Optional BLOCK
        if (idx < args.size() && args.get(idx).equalsIgnoreCase("BLOCK")) {
            if (idx + 1 >= args.size()) {
                return resp.error("ERR syntax error");
            }
            try {
                timeoutMs = Long.parseLong(args.get(idx + 1));
            } catch (NumberFormatException e) {
                return resp.error("ERR timeout is not an integer or out of range");
            }
            if (timeoutMs < 0) {
                return resp.error("ERR timeout is negative");
            }
            blocking = true;
            idx += 2;
        }

        if (idx >= args.size() || !args.get(idx).equalsIgnoreCase("STREAMS")) {
            return resp.error("ERR syntax error");
        }
        idx++;

        int remaining = args.size() - idx;
        if (remaining < 2 || remaining % 2 != 0) {
            return resp.error("ERR Unbalanced XREAD list of streams: for each stream key an ID or '$' must be specified.");
        }

        int n = remaining / 2;
        List<String> keys = args.subList(idx, idx + n);
        List<String> ids  = args.subList(idx + n, args.size());

        List<store.StreamId> startAfters = new ArrayList<>();
        for (String idStr : ids) {
            if(idStr.equals("$")){
                startAfters.add(null);
            }
            else{
                try {
                    startAfters.add(parseId(idStr));
                } catch (IllegalArgumentException e) {
                    return resp.error("ERR Invalid stream ID specified as stream command argument");
                }
            }
        }

        List<Object> result;
        if (blocking) {
            result = store.xreadMultiBlocking(keys, startAfters, timeoutMs);
        } else {
            result = store.xreadMulti(keys, startAfters);
        }

        if (result.isEmpty()) {
            return resp.nullArray();
        }
        return resp.encode(result);
    }

    private store.StreamId parseId(String s) {
        if (s.equals("-")) return new store.StreamId(0, 0);
        if (s.equals("+")) return new store.StreamId(Long.MAX_VALUE, Long.MAX_VALUE);
        int dash = s.indexOf('-');
        if (dash == -1) {
            long time = Long.parseLong(s);
            return new store.StreamId(time, 0);
        }
        long time = Long.parseLong(s.substring(0, dash));
        long seq = Long.parseLong(s.substring(dash + 1));
        return new store.StreamId(time, seq);
    }
}