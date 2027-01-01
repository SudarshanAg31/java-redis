import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import command.blpopCommand;
import command.command;
import command.configCommand;
import command.echoCommand;//server banane ke liye.
import command.getCommand;
import command.incrCommand;
import command.keysCommand;
import command.llenCommand;
import command.lpopCommand;
import command.lpushCommand;
import command.lrangeCommand;
import command.pingCommand;
import command.publishCommand;
import command.rpushCommand;
import command.setCommand;
import command.typeCommand;
import command.xaddCommand;
import command.xrangeCommand;
import command.xreadCommand;
import command.zaddCommand;
import protocol.resp;
import protocol.respParser;
import store.aofReplayer;
import store.aofWriter;
import store.rdbLoader;
import store.store;

public class Main {
  public static void main(String[] args){
    // ===== Parse --dir / --dbfilename flags =====
    for (int i = 0; i < args.length; i++) {
      if (args[i].equals("--dir") && i + 1 < args.length) {
          store.configDir = args[++i];
      } else if (args[i].equals("--dbfilename") && i + 1 < args.length) {
          store.configDbfilename = args[++i];
      }
      // ===== AOF flags (NEW) =====
      else if (args[i].equals("--appendonly") && i + 1 < args.length) {
        store.configAppendonly = args[++i];
      } else if (args[i].equals("--appenddirname") && i + 1 < args.length) {
        store.configAppenddirname = args[++i];
      } else if (args[i].equals("--appendfilename") && i + 1 < args.length) {
        store.configAppendfilename = args[++i];
      } else if (args[i].equals("--appendfsync") && i + 1 < args.length) {
        store.configAppendfsync = args[++i];
      }
    }
    // ===== AOF directory create (NEW) =====
    if (store.configAppendonly.equalsIgnoreCase("yes")) {
      try {
        Path aofDir = Paths.get(
            store.configDir, store.configAppenddirname
          );
          Files.createDirectories(aofDir);
          // ===== NEW: empty AOF file create =====
          Path aofFile = aofDir.resolve(store.configAppendfilename + ".1.incr.aof");
          if (!Files.exists(aofFile)) {
            Files.createFile(aofFile);
          }
          // Stage 5 — manifest file (NEW)
          Path manifestFile = aofDir.resolve(store.configAppendfilename + ".manifest");
          if(!Files.exists(manifestFile)){
        String manifestLine = "file " + store.configAppendfilename + ".1.incr.aof seq 1 type i\n";
        Files.writeString(manifestFile, manifestLine);
      }
      aofWriter.init(store.configDir, store.configAppenddirname, store.configAppendfilename);
    } 
    catch (IOException e) {
        System.out.println("AOF dir create error: " + e.getMessage());
      }
    }
    
    rdbLoader.loadRdb(store.configDir, store.configDbfilename);

    if (store.configAppendonly.equalsIgnoreCase("yes")) {
      aofReplayer.replay(store.configDir, store.configAppenddirname, store.configAppendfilename);
    }

    System.out.println("Logs from your program will appear here!");
    try( ServerSocket serverSocket = new ServerSocket(6379) ){
      serverSocket.setReuseAddress(true);
      while (true) { 
        Socket clientSocket = serverSocket.accept();
        Runnable task = () -> handleClient(clientSocket);
        Thread thread = new Thread(task);
        thread.start();
      }
    }
    catch (IOException e) {
      System.out.println("IOException: " + e.getMessage());
    }
  }
  public static void handleClient(Socket client) {
    boolean isMulti=false;
    List<List<String>> queuedCommands=new ArrayList<>();
    Map<String,Long> watchedKeys = new HashMap<>(); 
    Set<String> subscribedChannels = new HashSet<>();     
    boolean subscribedMode = false;   
    String clientId = java.util.UUID.randomUUID().toString();    // ← ADD (unique per connection)
    try (Socket s = client;
         InputStream in =s.getInputStream();
         OutputStream out =s.getOutputStream()) {
        // Client ka OutputStream register karo (delivery ke liye)
        store.clientStreams.put(clientId, out);          // ← ADD
      while (true) {
        List<String> request = respParser.parse(in);
        if (request == null) {
          break;
        }
        if (request.isEmpty()) {// *0\r\n...
        out.write("-ERR empty command\r\n".getBytes());
        out.flush();
        continue;
        } 
        String commandName = request.get(0);
        List<String> commandArgs = request.subList(1, request.size());
        // ============ MULTI ============
        if(commandName.equalsIgnoreCase("MULTI")){
          if(!commandArgs.isEmpty()){
            out.write("-ERR wrong number of arguments for 'multi' command\r\n".getBytes());
            out.flush();
            continue;
          }
          if(isMulti){
            out.write("-ERR MULTI calls can not be nested\r\n".getBytes());
            out.flush();
            continue;
          }
          isMulti = true;
          queuedCommands.clear();
          out.write("+OK\r\n".getBytes());
          out.flush();
          continue;
        }
         // ============ EXEC ============
         if (commandName.equalsIgnoreCase("EXEC")) {
           if (!commandArgs.isEmpty()) {
            out.write("-ERR wrong number of arguments for 'exec' command\r\n".getBytes());
            out.flush();
            continue;
          }
          if (!isMulti) {
            // Stage 1 — EXEC without MULTI
            out.write("-ERR EXEC without MULTI\r\n".getBytes());
            out.flush();
            continue;
          }
          boolean aborted=false;
          for(Map.Entry<String,Long>e:watchedKeys.entrySet()){
            if(store.getVersion(e.getKey())!=e.getValue()){
              aborted=true;
              break;
            }
          }
          if (aborted) {
            isMulti = false;
            queuedCommands.clear();
            watchedKeys.clear();
            out.write("*-1\r\n".getBytes());                 // ← null array
            out.flush();
            continue;
          }
          isMulti = false;                                      
          watchedKeys.clear();     
          ByteArrayOutputStream buf =new ByteArrayOutputStream();
          buf.writeBytes(("*" + queuedCommands.size() + "\r\n").getBytes());
          for(List<String> queued:queuedCommands){
            String qName=queued.get(0);
            List<String>qArgs=queued.subList(1, queued.size());
            byte[]r=executeCommand(qName,qArgs);
            buf.writeBytes(r); 
          }
          queuedCommands.clear();
          watchedKeys.clear();
          out.write(buf.toByteArray());
          out.flush();
          continue;
        }
        // ============ DISCARD (inline — queue nahi hota) ============
        if (commandName.equalsIgnoreCase("DISCARD")) {
          if (!commandArgs.isEmpty()) {
            out.write("-ERR wrong number of arguments for 'discard' command\r\n".getBytes());
              out.flush();
              continue;
            }
          if (!isMulti) {
            out.write("-ERR DISCARD without MULTI\r\n".getBytes());
            out.flush();
            continue;
          }
          isMulti = false;
          queuedCommands.clear();
          watchedKeys.clear();
          out.write("+OK\r\n".getBytes());
          out.flush();
          continue;
        }
        // ============ WATCH (inline — queue nahi hota) ============
        if (commandName.equalsIgnoreCase("WATCH")) {
          if (commandArgs.isEmpty()) {
              out.write("-ERR wrong number of arguments for 'watch' command\r\n".getBytes());
              out.flush();
              continue;
          }
          if (isMulti) {
              out.write("-ERR WATCH inside MULTI is not allowed\r\n".getBytes());
              out.flush();
              continue;
          }
          for (String key : commandArgs) {
              watchedKeys.put(key,store.getVersion(key));                   // store (next stage ke liye)
          }
          out.write("+OK\r\n".getBytes());
          out.flush();
          continue;
        }
        // ============ UNWATCH (inline — queue nahi hota) ============
        if (commandName.equalsIgnoreCase("UNWATCH")) {
            if (!commandArgs.isEmpty()) {
                out.write("-ERR wrong number of arguments for 'unwatch' command\r\n".getBytes());
                out.flush();
                continue;
            }
            watchedKeys.clear();
            out.write("+OK\r\n".getBytes());
            out.flush();
            continue;
        }
        // ============ SUBSCRIBE (inline — queue nahi hota) ============
        if (commandName.equalsIgnoreCase("SUBSCRIBE")) {
            if (commandArgs.isEmpty()) {
              out.write("-ERR wrong number of arguments for 'subscribe' command\r\n".getBytes());
              out.flush();
              continue;
            }
            for (String channel : commandArgs) {
              subscribedChannels.add(channel);
               // Global registry mein add
              store.channelSubscribers
              .computeIfAbsent(channel, k -> java.util.concurrent.ConcurrentHashMap.newKeySet())
              .add(clientId);
              // Response: ["subscribe", channel, count]
              List<Object> response = new ArrayList<>();
              response.add("subscribe");
              response.add(channel);
              response.add((long) subscribedChannels.size());
              byte[] respBytes = resp.encode(response);
              out.write(respBytes);
              out.flush();
            }
            subscribedMode = true;
            continue;
        }
        // ============ UNSUBSCRIBE (inline — queue nahi hota) ============
        if (commandName.equalsIgnoreCase("UNSUBSCRIBE")) {
            if (commandArgs.isEmpty()) {
                // No args — saare subscribed channels unsubscribe
                if (subscribedChannels.isEmpty()) {
                    // Koi subscribed channel nahi — empty response? Redis: ["unsubscribe", nil, 0]
                    List<Object> response = new ArrayList<>();
                    response.add("unsubscribe");
                    response.add(null);                  // null bulk string
                    response.add((long) 0);
                    out.write(resp.encode(response));
                    out.flush();
                    continue;
                }
                // Copy — iterate karte waqt modify nahi
                List<String> toUnsubscribe = new ArrayList<>(subscribedChannels);
                for (String channel : toUnsubscribe) {
                    subscribedChannels.remove(channel);
                    // Global registry se remove
                    Set<String> subs = store.channelSubscribers.get(channel);
                    if (subs != null) {
                        subs.remove(clientId);
                    }
                    List<Object> response = new ArrayList<>();
                    response.add("unsubscribe");
                    response.add(channel);
                    response.add((long) subscribedChannels.size());
                    out.write(resp.encode(response));
                    out.flush();
                }
                subscribedMode = false;
                continue;
            }
            // Specific channels
            for (String channel : commandArgs) {
                subscribedChannels.remove(channel);
                // Global registry se remove
                Set<String> subs = store.channelSubscribers.get(channel);
                if (subs != null) {
                    subs.remove(clientId);
                }
                List<Object> response = new ArrayList<>();
                response.add("unsubscribe");
                response.add(channel);
                response.add((long) subscribedChannels.size());
                out.write(resp.encode(response));
                out.flush();
            }
            // Last channel unsubscribe → subscribedMode false
            if (subscribedChannels.isEmpty()) {
                subscribedMode = false;
            }
            continue;
        }
        // ============ isMulti == true → QUEUE ============
        if(isMulti){
          queuedCommands.add(new ArrayList<>(request));
          out.write("+QUEUED\r\n".getBytes());
          out.flush();
          continue;
        }
        // ============ subscribedMode restriction ============
        if (subscribedMode) {
            String c = commandName.toUpperCase();
            boolean allowed = c.equals("UNSUBSCRIBE") || c.equals("PSUBSCRIBE") 
                           || c.equals("PUNSUBSCRIBE") || c.equals("PING") || c.equals("QUIT");
            if (!allowed) {
                out.write(("-ERR Can't execute '" + commandName.toLowerCase() 
                           + "': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context\r\n").getBytes());
                out.flush();
                continue;
            }
            if(c.equals("PING")){
              List<Object>pongResp=new ArrayList<>();
              pongResp.add("Pong");
              pongResp.add("");
              out.write(resp.encode(pongResp));
              out.flush();
              continue;
            }
            // Allowed — normal dispatch (PING special aage ka stage)
        }
        // ============ Normal dispatch (isMulti == false) ============
        byte[] response =executeCommand (commandName,commandArgs);
        // AOF — write command ho to append karo
        if (isWriteCommand(commandName)) {
            aofWriter.appendCommand(request);   // poori request (command + args)
        }
        out.write(response);
        out.flush();
      }
    } catch (IOException e) {
      System.out.println("IOException: " + e.getMessage());
    } catch (Exception e) {
      throw new RuntimeException(e);
    }finally{
      // Cleanup — client disconnect pe remove
      store.clientStreams.remove(clientId);            // ← ADD (finally)
      // channelSubscribers se bhi remove (aage ka stage — UNSUBSCRIBE)
    }
  }

  public static byte[] executeCommand(String commandName, List<String> commandArgs) {
    command command;
    if (commandName.equalsIgnoreCase("PING")) {
        command = new pingCommand();
    }
    else if (commandName.equalsIgnoreCase("ECHO")) {
        command = new echoCommand();
    }
    else if (commandName.equalsIgnoreCase("SET")) {
        command = new setCommand();
    }
    else if (commandName.equalsIgnoreCase("GET")) {
        command = new getCommand();
    }
    else if (commandName.equalsIgnoreCase("RPUSH")) {
        command = new rpushCommand();
    }
    else if (commandName.equalsIgnoreCase("LRANGE")) {
        command = new lrangeCommand();
    }
    else if (commandName.equalsIgnoreCase("LPUSH")) {
        command = new lpushCommand();
    }
    else if (commandName.equalsIgnoreCase("LLEN")) {
        command = new llenCommand();
    }
    else if (commandName.equalsIgnoreCase("LPOP")) {
        command = new lpopCommand();
    }
    else if (commandName.equalsIgnoreCase("BLPOP")) {
        command = new blpopCommand();
    }
    else if (commandName.equalsIgnoreCase("TYPE")) {
        command = new typeCommand();
    }
    else if (commandName.equalsIgnoreCase("XADD")) {
        command = new xaddCommand();
    }
    else if (commandName.equalsIgnoreCase("XRANGE")) {
        command = new xrangeCommand();
    }
    else if (commandName.equalsIgnoreCase("XREAD")) {
        command = new xreadCommand();
    }
    else if (commandName.equalsIgnoreCase("INCR")) {
        command = new incrCommand();
    }
    else if (commandName.equalsIgnoreCase("CONFIG")) {     // ← ADD
        command = new configCommand();
    }
    else if (commandName.equalsIgnoreCase("KEYS")) {
    command = new keysCommand();
    }
    else if (commandName.equalsIgnoreCase("PUBLISH")) {
    command = new publishCommand();
    }
    else if (commandName.equalsIgnoreCase("ZADD")) {
    command = new zaddCommand();
    }
    else {
        return "-ERR unknown command\r\n".getBytes();
    }
    return command.execute(commandArgs);
  }

  public static boolean isWriteCommand(String commandName) {
      String c = commandName.toUpperCase();
      return c.equals("SET") || c.equals("INCR") || c.equals("RPUSH") 
      || c.equals("LPUSH") || c.equals("LPOP") || c.equals("XADD")
      || c.equals("DEL") || c.equals("EXPIRE");
    }
} 