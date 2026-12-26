package store;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;

import protocol.respParser;

public class aofReplayer {


    private static String readManifest(String dir, String appenddirname, String appendfilename) {
        try {
            Path manifestPath = Paths.get(dir, appenddirname, appendfilename + ".manifest");
            if (!Files.exists(manifestPath)) return null;

            List<String> lines = Files.readAllLines(manifestPath, StandardCharsets.UTF_8);
            for (String line : lines) {
                String[] parts = line.trim().split("\\s+");
                if (parts.length >= 6 && parts[0].equals("file") && parts[5].equals("i")) {
                    return parts[1];
                }
            }
        } catch (IOException e) {
            System.out.println("AOF manifest read error: " + e.getMessage());
        }
        return null;
    }

    public static void replay(String dir, String appenddirname, String appendfilename) {
        if (!store.configAppendonly.equalsIgnoreCase("yes")) return;

        String activeAofFileName = readManifest(dir, appenddirname, appendfilename);
        if (activeAofFileName == null) return;

        Path aofPath = Paths.get(dir, appenddirname, activeAofFileName);
        if (!Files.exists(aofPath)) return;

        try (InputStream in = Files.newInputStream(aofPath)) {
            while (true) {
                List<String> request = respParser.parse(in);
                if (request == null) break;              // EOF
                if (request.isEmpty()) continue;

                String commandName = request.get(0);
                List<String> commandArgs = request.subList(1, request.size());

                // Inline dispatch — Main.executeCommand call NAHI (default package import issue)
                replayCommand(commandName, commandArgs);
            }
        } catch (IOException e) {
            System.out.println("AOF replay error: " + e.getMessage());
        }
    }

    private static void replayCommand(String commandName, List<String> commandArgs) {
        command.command command;
        if (commandName.equalsIgnoreCase("SET")) {
            command = new command.setCommand();
        }
        else if (commandName.equalsIgnoreCase("INCR")) {
            command = new command.incrCommand();
        }
        else if (commandName.equalsIgnoreCase("RPUSH")) {
            command = new command.rpushCommand();
        }
        else if (commandName.equalsIgnoreCase("LPUSH")) {
            command = new command.lpushCommand();
        }
        else if (commandName.equalsIgnoreCase("LPOP")) {
            command = new command.lpopCommand();
        }
        else if (commandName.equalsIgnoreCase("XADD")) {
            command = new command.xaddCommand();
        }
        else if (commandName.equalsIgnoreCase("DEL")) {
            // DEL abhi implement nahi — skip
            return;
        }
        else if (commandName.equalsIgnoreCase("EXPIRE")) {
            // EXPIRE abhi implement nahi — skip
            return;
        }
        else {
            // Read commands / unknown — skip (AOF mein sirf write commands hote hain)
            return;
        }
        command.execute(commandArgs);
    }
}