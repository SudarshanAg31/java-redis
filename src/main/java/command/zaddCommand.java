package command;

import protocol.resp;
import store.store;
import java.util.List;

public class zaddCommand implements command {
    @Override
    public byte[] execute(List<String> args) {
        if (args.size() < 3 || (args.size() % 2) == 0) {
            return resp.error("ERR wrong number of arguments for 'zadd' command");
        }
        String key = args.get(0);
        List<String> scoreMemberPairs = args.subList(1, args.size());
        int added = store.zadd(key, scoreMemberPairs);
        return resp.integer(added);
    }
}