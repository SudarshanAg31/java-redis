package command;

import java.util.ArrayList;
import java.util.List;

import protocol.resp;
import store.store;

public class keysCommand implements command{

    @Override
    public byte[] execute(List<String> args) {
     if (args.size() != 1) {
            return resp.error("ERR wrong number of arguments for 'keys' command");
        }
        String pattern = args.get(0);
        // Stage 2: pattern "*" → sab keys
        // Simple: Store.data.keySet() return karo
        List<Object> keys = new ArrayList<>();
        for (String key : store.data.keySet()) {
            if (pattern.equals("*") || key.matches(pattern.replace("*", ".*"))) {
                keys.add(key);
            }
        }
        return resp.encode(keys);
    }
    
}
