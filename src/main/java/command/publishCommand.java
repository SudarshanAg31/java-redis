package command;

import java.util.List;
import java.util.Set;

import protocol.resp;
import store.store;

public class publishCommand implements command{

    @Override
    public byte[] execute(List<String> args) {
        if (args.size() != 2) {
            return resp.error("ERR wrong number of arguments for 'publish' command");
        }
        String channel = args.get(0);
        // args.get(1) = message — abhi deliver nahi (aage ka stage)
        Set<String> subscribers = store.channelSubscribers.get(channel);
        int count = (subscribers == null) ? 0 : subscribers.size();
        return resp.integer(count);
    }
    
}
