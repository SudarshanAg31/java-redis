package command;

import java.util.List;

import protocol.resp;

public class multiCommand implements command{

    @Override
    public byte[] execute(List<String> args) {
        if(args.size()!=1){
            return resp.error("ERR wrong number of arguments for'multi' command");
        }
        return resp.simpleString("OK");
    }
    
}
