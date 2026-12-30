package command;

import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import protocol.resp;
import store.store;

public class publishCommand implements command {
    @Override
    public byte[] execute(List<String> args) {
        if (args.size() != 2) {
            return resp.error("ERR wrong number of arguments for 'publish' command");
        }
        String channel = args.get(0);
        String message = args.get(1);
        Set<String> subscribers = store.channelSubscribers.get(channel);
        if (subscribers == null || subscribers.isEmpty()) {
            return resp.integer(0);                      // no subscribers
        }
        // Delivery message: ["message", channel, message]
        List<Object> messageArray = new ArrayList<>();
        messageArray.add("message");
        messageArray.add(channel);
        messageArray.add(message);
        byte[] messageBytes = resp.encode(messageArray);
        int deliveredCount = 0;
        for (String clientId : subscribers) {
            OutputStream out = store.clientStreams.get(clientId);
            if (out != null) {
                try {
                    out.write(messageBytes);
                    out.flush();
                    deliveredCount++;
                } catch (IOException e) {
                    // Client disconnect — skip (cleanup finally mein)
                }
            }
        }
        return resp.integer(deliveredCount);
    }
}