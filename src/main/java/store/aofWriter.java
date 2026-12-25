package store;

import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;

public class aofWriter {
    private static String activeAofFileName = null;   // manifest se read
    private static boolean initialized = false;
    /**
     * Manifest read karo — type i entry se active AOF file name nikalo.
     * Startup pe ek baar call karo.
     */
    public static void init(String dir, String appenddirname, String appendfilename) {
        if (!store.configAppendonly.equalsIgnoreCase("yes")) return;
        try {
            Path manifestPath = Paths.get(dir, appenddirname, appendfilename + ".manifest");
            if (!Files.exists(manifestPath)) return;

            List<String> lines = Files.readAllLines(manifestPath, StandardCharsets.UTF_8);
            for (String line : lines) {
                // Format: "file <name> seq <n> type i"
                String[] parts = line.trim().split("\\s+");
                if (parts.length >= 6 && parts[0].equals("file") && parts[5].equals("i")) {
                    activeAofFileName = parts[1];
                    break;
                }
            }
            initialized = true;
        } catch (IOException e) {
            System.out.println("AOF manifest read error: " + e.getMessage());
        }
    }

    /**
     * Write command ko AOF file mein append karo (RESP format).
     * appendfsync always pe flush (fsync) karo.
     */
    public static void appendCommand(List<String> request) {
        if (!initialized || activeAofFileName == null) return;
        if (!store.configAppendonly.equalsIgnoreCase("yes")) return;

        try {
            Path aofPath = Paths.get(store.configDir, store.configAppenddirname, activeAofFileName);
            byte[] resp = encodeResp(request);

            try (FileOutputStream fos = new FileOutputStream(aofPath.toFile(), true)) {
                fos.write(resp);
                fos.flush();
                if (store.configAppendfsync.equalsIgnoreCase("always")) {
                    fos.getFD().sync();   // force to disk
                }
            }
        } catch (IOException e) {
            System.out.println("AOF append error: " + e.getMessage());
        }
    }

    /**
     * List<String> → RESP array of bulk strings.
     * Example: ["SET","foo","100"] → "*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\n100\r\n"
     */
    private static byte[] encodeResp(List<String> args) {
        StringBuilder sb = new StringBuilder();
        sb.append("*").append(args.size()).append("\r\n");
        for (String a : args) {
            sb.append("$").append(a.getBytes(StandardCharsets.UTF_8).length).append("\r\n");
            sb.append(a).append("\r\n");
        }
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }
}
