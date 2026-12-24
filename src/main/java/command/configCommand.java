package command;

import java.util.ArrayList;
import java.util.List;

import protocol.resp;
import store.store;

public class configCommand implements command{

    @Override
    public byte[] execute(List<String> args) {
        if(args.size()!=2){
            return resp.error("ERR wrong number of arguments for 'config|get' command");
        }
        String subcommand=args.get(0);
        if(!subcommand.equalsIgnoreCase("GET")){
            return resp.error("ERR unknown subcommand '" + subcommand + "'. Try CONFIG HELP.");
        }
        String param=args.get(1).toLowerCase();
        String value;
        switch (param) {
            case "dir":
                value=store.configDir;
                break;
            case "dbfilename":
                value=store.configDbfilename;
                break;
            // ===== AOF defaults (NEW) =====
            case "appendonly":
                value = store.configAppendonly;
                break;
            case "appenddirname":
                value = store.configAppenddirname;
                break;
            case "appendfilename":
                value = store.configAppendfilename;
                break;
            case "appendfsync":
                value = store.configAppendfsync;
                break;
            default:
                return resp.encode(new ArrayList<>());
        }
        List<Object> result = new ArrayList<>();
        result.add(param);
        result.add(value);
        return resp.encode(result);
    }
    
}
