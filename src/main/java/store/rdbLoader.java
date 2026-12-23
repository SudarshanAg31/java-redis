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
        
        Long pendingExpiry = null;     
        // 2. Parse databases
        while (true) {
            int opcode = in.read();
            if (opcode == -1) break;  // EOF
            if (opcode == 0xFF) break; // EOF opcode
            
            if (opcode == 0xFE) {  // SELECTDB
                readLength(in);    // db number — skip
                continue;
            }
            if (opcode == 0xFC) {               // EXPIRETIME_MS (8 bytes, little-endian)
            pendingExpiry = readLongLittleEndian(in);
            continue;                       // next iteration TYPE read karega
            }
            if (opcode == 0xFD) {               // EXPIRETIME (4 bytes, little-endian, seconds)
            long sec = readIntLittleEndian(in);
            pendingExpiry = sec * 1000L;    // seconds → ms
            continue;
            }
            // Key-value pair: opcode is TYPE
            if (opcode == 0x00) {  // string type
                String key = readString(in);
                String value = readString(in);
                if (pendingExpiry != null) {
                store.setWithExpiryMs(key, value, pendingExpiry - System.currentTimeMillis());
                pendingExpiry = null;
                } else {
                    store.set(key, value);
                }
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
    // 8 bytes little-endian long
    private static long readLongLittleEndian(InputStream in) throws IOException {
        byte[] buf = new byte[8];
        int read = in.read(buf);
        if (read != 8) throw new IOException("Short read");
        long result = 0;
        for (int i = 7; i >= 0; i--) {
            result = (result << 8) | (buf[i] & 0xFF);
        }
        return result;
    }

    // 4 bytes little-endian int
    private static long readIntLittleEndian(InputStream in) throws IOException {
        byte[] buf = new byte[4];
        int read = in.read(buf);
        if (read != 4) throw new IOException("Short read");
        long result = 0;
        for (int i = 3; i >= 0; i--) {
            result = (result << 8) | (buf[i] & 0xFF);
        }
        return result;
    }
}