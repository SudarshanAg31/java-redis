package store;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

public class rdbLoader {
    
    public static void loadRdb(String dir, String filename) {
        Path path = Paths.get(dir, filename);
        if (!Files.exists(path)) {
            return;  // file nahi hai — empty database
        }
        try (InputStream in = Files.newInputStream(path)) {
            parseRdb(in);
        } catch (IOException e) {
            System.out.println("RDB load error: " + e.getMessage());
        }
    }
    
    private static void parseRdb(InputStream in) throws IOException {
        // 1. Magic "REDIS" + version (9 bytes) — skip
        byte[] header = new byte[9];
        if (in.read(header) != 9) return;
        
        // 2. Parse databases
        while (true) {
            int opcode = in.read();
            if (opcode == -1) break;  // EOF
            if (opcode == 0xFF) break; // EOF opcode
            
            if (opcode == 0xFE) {  // SELECTDB
                readLength(in);    // db number — skip
                continue;
            }
            
            // Key-value pair: opcode is TYPE
            if (opcode == 0x00) {  // string type
                String key = readString(in);
                String value = readString(in);
                store.set(key, value);  // Store mein daalo
            }
            // Aage ke stages mein aur types (list, set, etc.)
        }
    }
    
    private static String readString(InputStream in) throws IOException {
        int len = readLength(in);
        byte[] data = new byte[len];
        in.read(data);
        return new String(data, "UTF-8");
    }
    
    private static int readLength(InputStream in) throws IOException {
        int first = in.read();
        if (first == -1) throw new IOException("EOF");
        int type = (first & 0xC0) >> 6;
        if (type == 0) {        // 00 → 6-bit
            return first & 0x3F;
        } else if (type == 1) { // 01 → 14-bit
            int second = in.read();
            return ((first & 0x3F) << 8) | second;
        } else if (first == 0x80) { // 10 → 32-bit
            byte[] buf = new byte[4];
            in.read(buf);
            return ((buf[0] & 0xFF) << 24) | ((buf[1] & 0xFF) << 16) 
                 | ((buf[2] & 0xFF) << 8) | (buf[3] & 0xFF);
        } else {
            // 11 → special encoding (integer/LZF)
            // Stage 2 mein shayad nahi aaye, par handle karna padega
            throw new IOException("Special encoding not yet supported");
        }
    }
}