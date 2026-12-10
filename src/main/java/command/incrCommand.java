package command;

import java.util.List;

import protocol.resp;
import store.store;

public class incrCommand implements command{

    @Override
    public byte[] execute(List<String> args) {
        if(args.size()!=1){
            return resp.error("ERR worng number of arguments for 'incr' command");
        }
        try {
            long value=store.incr(args.get(0));
            return resp.integer(value);
        } catch (NumberFormatException e) {
            return resp.error("ERR value is not an integer or out of range");
        }
    }
}
