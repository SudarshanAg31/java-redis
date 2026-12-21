import socket
import sys
import time
import threading

def encode_resp(*args):
    """Encode a command as RESP array of bulk strings."""
    out = f"*{len(args)}\r\n".encode()
    for a in args:
        a = str(a)
        b = a.encode('utf-8')
        out += f"${len(b)}\r\n".encode() + b + b"\r\n"
    return out


def recv_exact(sock, length):
    """Read exactly length bytes from the socket or raise if it closes."""
    chunks = bytearray()
    while len(chunks) < length:
        chunk = sock.recv(length - len(chunks))
        if not chunk:
            raise ConnectionError("Socket closed while reading RESP response")
        chunks.extend(chunk)
    return bytes(chunks)


def read_resp_line(sock):
    """Read one RESP line, excluding its trailing CRLF."""
    line = bytearray()
    while not line.endswith(b"\r\n"):
        chunk = sock.recv(1)
        if not chunk:
            raise ConnectionError("Socket closed while reading RESP line")
        line.extend(chunk)
    return bytes(line[:-2])


def decode_resp(sock):
    """Read one RESP2 response from socket."""
    first = sock.recv(1)
    if not first:
        return ("CLOSED", None)

    prefix = first.decode("ascii")
    line = read_resp_line(sock)

    if prefix == "+":
        return ("SIMPLE", line.decode("utf-8"))
    elif prefix == "-":
        return ("ERROR", line.decode("utf-8"))
    elif prefix == ":":
        return ("INTEGER", int(line))
    elif prefix == "$":
        length = int(line)
        if length == -1:
            return ("NULL", None)
        data = recv_exact(sock, length + 2)
        if not data.endswith(b"\r\n"):
            raise ValueError("Malformed RESP bulk string: missing CRLF")
        return ("BULK", data[:-2].decode("utf-8"))
    elif prefix == "*":
        count = int(line)
        if count == -1:
            return ("NULL_ARRAY", None)
        return ("ARRAY", [decode_resp(sock) for _ in range(count)])
    else:
        return ("UNKNOWN", prefix + line.decode("utf-8"))


def send(sock, *args):
    """Send command, print request and response."""
    req = encode_resp(*args)
    print(f">>> {list(args)}")
    print(f"    raw req: {req!r}")
    sock.sendall(req)
    resp = decode_resp(sock)
    print(f"<<< {resp}")
    print()
    return resp



def xread_block_client(name, host, port, keys, ids, timeout_ms, results, sent_event=None):
    """Run XREAD BLOCK on its own connection so other commands can proceed."""
    client_sock = None
    try:
        client_sock = socket.create_connection((host, port), timeout=5)
        # Give finite BLOCK requests a little extra time to receive the reply.
        # BLOCK 0 means wait forever, so do not impose a client-side timeout.
        if timeout_ms == 0:
            client_sock.settimeout(None)
        else:
            client_sock.settimeout(max(5.0, timeout_ms / 1000.0 + 3.0))

        args = ["XREAD", "BLOCK", str(timeout_ms), "STREAMS"] + keys + ids
        req = encode_resp(*args)

        start = time.monotonic()
        client_sock.sendall(req)
        print(f"[{name}] XREAD BLOCK {timeout_ms} sent")
        if sent_event is not None:
            sent_event.set()

        resp = decode_resp(client_sock)
        elapsed = time.monotonic() - start
        print(f"[{name}] Got after {elapsed:.3f}s: {resp}")
        results[name] = (resp, elapsed)
    except Exception as exc:
        results[name] = (("CLIENT_ERROR", str(exc)), None)
        print(f"[{name}] Client error: {exc}")
    finally:
        if sent_event is not None:
            sent_event.set()
        if client_sock is not None:
            client_sock.close()


def run_command(host, port, *args):
    """Execute one command using a short-lived connection."""
    with socket.create_connection((host, port), timeout=5) as command_sock:
        command_sock.sendall(encode_resp(*args))
        return decode_resp(command_sock)


def run_blocking_xread_tests(host, port):
    """Run all XREAD BLOCK checks."""
    prefix = f"xread_block_test_{time.time_ns()}"
    
    # ---- Test 1: Data already exists ----
    stream_existing = f"{prefix}_existing"
    print("\n=== XREAD BLOCK Test 1: Data exists, immediate return ===")
    print("[Setup] XADD:", run_command(host, port, "XADD", stream_existing, "0-1", "temp", "95"))
    
    results = {}
    t = threading.Thread(
        target=xread_block_client,
        args=("A", host, port, [stream_existing], ["0-0"], 1000, results),
    )
    t.start()
    t.join(timeout=3)
    print("Result:", results.get("A", "Timeout"))
    
    # ---- Test 2: Blocks, XADD arrives ----
    stream_new = f"{prefix}_new"
    print("\n=== XREAD BLOCK Test 2: XADD arrives while blocked ===")
    results = {}
    sent_event = threading.Event()
    t = threading.Thread(
        target=xread_block_client,
        args=("B", host, port, [stream_new], ["0-0"], 3000, results, sent_event),
    )
    t.start()
    sent_event.wait(timeout=2)
    time.sleep(0.1)
    print("[XADD] Response:", run_command(host, port, "XADD", stream_new, "0-1", "temp", "96"))
    t.join(timeout=4)
    print("Result:", results.get("B", "Timeout"))
    
    # ---- Test 3: Timeout ----
    stream_timeout = f"{prefix}_timeout"
    print("\n=== XREAD BLOCK Test 3: Timeout ===")
    results = {}
    t = threading.Thread(
        target=xread_block_client,
        args=("C", host, port, [stream_timeout], ["0-0"], 500, results),
    )
    t.start()
    t.join(timeout=3)
    print("Result:", results.get("C", "Timeout"))
    
    # ---- Test 4: Multi-stream, one gets data ----
    stream_a = f"{prefix}_a"
    stream_b = f"{prefix}_b"
    print("\n=== XREAD BLOCK Test 4: Multi-stream block ===")
    results = {}
    sent_event = threading.Event()
    t = threading.Thread(
        target=xread_block_client,
        args=("D", host, port, [stream_a, stream_b], ["0-0", "0-0"], 3000, results, sent_event),
    )
    t.start()
    sent_event.wait(timeout=2)
    time.sleep(0.1)
    print("[XADD stream B]:", run_command(host, port, "XADD", stream_b, "0-1", "x", "y"))
    t.join(timeout=4)
    print("Result:", results.get("D", "Timeout"))
    
    # ---- Test 5: $ blocks, XADD unblocks ----
    stream_dollar = f"{prefix}_dollar"
    print("\n=== XREAD BLOCK Test 5: $ with immediate XADD ===")
    print("[Setup] XADD:", run_command(host, port, "XADD", stream_dollar, "0-1", "temperature", "96"))
    
    results = {}
    sent_event = threading.Event()
    t = threading.Thread(
        target=xread_block_client,
        args=("E", host, port, [stream_dollar], ["$"], 0, results, sent_event),
    )
    t.start()
    sent_event.wait(timeout=2)
    time.sleep(0.3)   # ensure blocked
    print("[XADD 0-2]:", run_command(host, port, "XADD", stream_dollar, "0-2", "temperature", "95"))
    t.join(timeout=3)
    print("Result:", results.get("E", "Timeout"))
    # Expect: E returns with [(stream_dollar, [(0-2, [temperature, 95])])]
    
    # ---- Test 6: $ with timeout ----
    print("\n=== XREAD BLOCK Test 6: $ with timeout, no XADD ===")
    results = {}
    t = threading.Thread(
        target=xread_block_client,
        args=("F", host, port, [stream_dollar], ["$"], 500, results),
    )
    t.start()
    t.join(timeout=3)
    print("Result:", results.get("F", "Timeout"))
    # Expect: F returns None after ~500ms
    
    # ---- Test 7: $ snapshot behavior ----
    print("\n=== XREAD BLOCK Test 7: $ snapshot (not dynamic) ===")
    # Stream now has 0-1, 0-2. $ should resolve to 0-2
    results = {}
    sent_event = threading.Event()
    t = threading.Thread(
        target=xread_block_client,
        args=("G", host, port, [stream_dollar], ["$"], 0, results, sent_event),
    )
    t.start()
    sent_event.wait(timeout=2)
    time.sleep(0.3)
    print("[XADD 0-3]:", run_command(host, port, "XADD", stream_dollar, "0-3", "x", "y"))
    t.join(timeout=3)
    print("Result:", results.get("G", "Timeout"))
    # Expect: G returns only 0-3 (snapshot was 0-2), not 0-1 or 0-2
    
    # ---- Test 8: Non-blocking $ ----
    print("\n=== XREAD BLOCK Test 8: Non-blocking $ ===")
    resp = run_command(host, port, "XREAD", "STREAMS", stream_dollar, "$")
    print(f"Non-blocking $: {resp}")
    # Expect: (NULL_ARRAY, None) — nil
    
    # ---- Test 9: Multiple streams with $ ----
    stream_t2a = f"{prefix}_t2a"
    stream_t2b = f"{prefix}_t2b"
    print("\n=== XREAD BLOCK Test 9: Multi-stream, $ for one ===")
    run_command(host, port, "XADD", stream_t2a, "0-1", "a", "1")
    run_command(host, port, "XADD", stream_t2b, "0-5", "b", "2")
    
    results = {}
    sent_event = threading.Event()
    t = threading.Thread(
        target=xread_block_client,
        args=("H", host, port, [stream_t2a, stream_t2b], ["$", "$"], 0, results, sent_event),
    )
    t.start()
    sent_event.wait(timeout=2)
    time.sleep(0.3)
    print("[XADD t2b 0-6]:", run_command(host, port, "XADD", stream_t2b, "0-6", "b", "3"))
    t.join(timeout=3)
    print("Result:", results.get("H", "Timeout"))
    # Expect: H returns only t2b's 0-6 (both $ snapshots preserved)
def main():
    host, port = "127.0.0.1", 6379
    if len(sys.argv) > 1:
        port = int(sys.argv[1])

    try:
        sock = socket.create_connection((host, port), timeout=5)
    except OSError as exc:
        raise SystemExit(
            f"Cannot connect to Redis server at {host}:{port}. "
            "Start the server and verify the host/port, then retry."
        ) from exc
    print(f"Connected to {host}:{port}\n")

    # ---------- PING ----------
    send(sock, "PING")

    # ---------- ECHO ----------
    send(sock, "ECHO", "hello")
    send(sock, "ECHO", "hello world")
    send(sock, "ECHO", "hello", "world")   # should error

    # ---------- SET / GET ----------
    send(sock, "SET", "name", "Alice")
    send(sock, "GET", "name")
    send(sock, "GET", "missing")

    # ---------- SET with PX ----------
    send(sock, "SET", "foo", "bar", "PX", "100")
    send(sock, "GET", "foo")
    time.sleep(0.2)
    send(sock, "GET", "foo")   # should be nil after 200ms

    # ---------- SET with EX ----------
    send(sock, "SET", "tmp", "value", "EX", "1")
    send(sock, "GET", "tmp")
    time.sleep(1.5)
    send(sock, "GET", "tmp")   # should be nil

    # ---------- RPUSH single ----------
    send(sock, "RPUSH", "list_key", "foo")
    send(sock, "RPUSH", "list_key", "bar")
    send(sock, "RPUSH", "list_key", "baz")

    # ---------- RPUSH multiple ----------
    send(sock, "RPUSH", "list2", "a", "b", "c")
    send(sock, "RPUSH", "list2", "d", "e")

    # ---------- Errors ----------
    send(sock, "RPUSH", "list_key")           # no value
    send(sock, "RPUSH")                       # no args
    send(sock, "GET")                          # no key
    send(sock, "SET", "k", "v", "PX", "abc")  # invalid integer
    send(sock, "SET", "k", "v", "PX", "-5")   # negative time
    send(sock, "SET", "k", "v", "XX", "100")  # unknown option
    send(sock, "FOOBAR")                       # unknown command
    # ---------- LRANGE tests ----------
    send(sock, "RPUSH", "my_list", "a", "b", "c", "d", "e")   # create

    send(sock, "LRANGE", "my_list", "0", "1")     # → ["a","b"]
    send(sock, "LRANGE", "my_list", "2", "4")     # → ["c","d","e"]
    send(sock, "LRANGE", "my_list", "0", "4")     # → ["a","b","c","d","e"]
    send(sock, "LRANGE", "my_list", "2", "2")     # → ["c"]
    send(sock, "LRANGE", "my_list", "0", "0")     # → ["a"]

    # Edge cases
    send(sock, "LRANGE", "missing", "0", "5")     # → *0 (empty array)
    send(sock, "LRANGE", "my_list", "5", "10")    # → *0 (start OOB)
    send(sock, "LRANGE", "my_list", "10", "15")   # → *0 (start OOB)
    send(sock, "LRANGE", "my_list", "2", "100")   # → ["c","d","e"] (stop clamped)
    send(sock, "LRANGE", "my_list", "3", "2")     # → *0 (start > stop)

    # Error cases
    send(sock, "LRANGE", "my_list")               # → error (args)
    send(sock, "LRANGE", "my_list", "0")          # → error (args)
    send(sock, "LRANGE", "my_list", "abc", "2")   # → error (not integer)
    send(sock, "LRANGE", "my_list", "-1", "2")    # → error (negative)
    send(sock, "RPUSH", "neg_list", "a", "b", "c", "d", "e")

    send(sock, "LRANGE", "neg_list", "-2", "-1")    # → [d, e]
    send(sock, "LRANGE", "neg_list", "0", "-3")     # → [a, b, c]
    send(sock, "LRANGE", "neg_list", "2", "-1")     # → [c, d, e]
    send(sock, "LRANGE", "neg_list", "-5", "-1")    # → [a, b, c, d, e]  (full list)
    send(sock, "LRANGE", "neg_list", "-5", "-5")    # → [a]
    send(sock, "LRANGE", "neg_list", "-1", "-1")    # → [e]

    # Out of range negative
    send(sock, "LRANGE", "neg_list", "-6", "-1")    # → [a, b, c, d, e]  (start clamped to 0)
    send(sock, "LRANGE", "neg_list", "0", "-6")     # → []               (stop still negative → empty)
    send(sock, "LRANGE", "neg_list", "-6", "-6")    # → []               (both -6 → start 0, stop -1 → empty)

    # Mixed
    send(sock, "LRANGE", "neg_list", "-100", "100") # → [a, b, c, d, e]
    send(sock, "LRANGE", "neg_list", "-3", "-2")    # → [c, d]
    # ---------- LPUSH ----------
    send(sock, "LPUSH", "lpush_list", "c")
    # Expected: (INTEGER, 1)

    send(sock, "LPUSH", "lpush_list", "b", "a")
    # Expected: (INTEGER, 3)

    send(sock, "LRANGE", "lpush_list", "0", "-1")
    # Expected: [a, b, c]

    # Fresh list with multiple
    send(sock, "LPUSH", "lpush2", "x", "y", "z")
    # Expected: (INTEGER, 3)

    send(sock, "LRANGE", "lpush2", "0", "-1")
    # Expected: [z, y, x]   (reversed!)

    # Mix LPUSH and RPUSH
    send(sock, "LPUSH", "mixed", "b")
    send(sock, "LPUSH", "mixed", "a")
    send(sock, "RPUSH", "mixed", "c")
    send(sock, "RPUSH", "mixed", "d")
    # List is now [a, b, c, d]

    send(sock, "LRANGE", "mixed", "0", "-1")
    # Expected: [a, b, c, d]

    # Errors
    send(sock, "LPUSH", "key")          # error (no values)
    send(sock, "LPUSH")                  # error (no args)
    # ---------- LLEN ----------
    send(sock, "RPUSH", "llen_list", "a", "b", "c", "d")
    # Expected: (INTEGER, 4)

    send(sock, "LLEN", "llen_list")
    # Expected: (INTEGER, 4)

    send(sock, "LPUSH", "llen_list", "x")
    # Expected: (INTEGER, 5)

    send(sock, "LLEN", "llen_list")
    # Expected: (INTEGER, 5)

    send(sock, "LLEN", "missing_list")
    # Expected: (INTEGER, 0)

    # Errors
    send(sock, "LLEN")                     # error (no key)
    send(sock, "LLEN", "key1", "key2")     # error (too many args)
    
    # ---------- LPOP ----------
    send(sock, "RPUSH", "lpop_list", "one", "two", "three", "four", "five")
    # Expected: (INTEGER, 5)

    send(sock, "LPOP", "lpop_list")
    # Expected: (BULK, "one")

    send(sock, "LRANGE", "lpop_list", "0", "-1")
    # Expected: ["two", "three", "four", "five"]

    send(sock, "LPOP", "lpop_list")
    # Expected: (BULK, "two")

    send(sock, "LPOP", "lpop_list")
    # Expected: (BULK, "three")

    send(sock, "LLEN", "lpop_list")
    # Expected: (INTEGER, 2)

    send(sock, "LPOP", "lpop_list")
    # Expected: (BULK, "four")

    send(sock, "LPOP", "lpop_list")
    # Expected: (BULK, "five")

    send(sock, "LPOP", "lpop_list")
    # Expected: (NULL, None)          ← empty now

    send(sock, "LLEN", "lpop_list")
    # Expected: (INTEGER, 0)

    # Missing list
    send(sock, "LPOP", "never_existed")
    # Expected: (NULL, None)

    # Errors
    send(sock, "LPOP")
    # Expected: error

    send(sock, "LPOP", "key1", "key2")
    # Expected: error
    # ---------- LPOP with count ----------
    send(sock, "RPUSH", "pop_list", "one", "two", "three", "four", "five")
    # Expected: (INTEGER, 5)

    send(sock, "LPOP", "pop_list", "2")
    # Expected: (ARRAY, [one, two])

    send(sock, "LRANGE", "pop_list", "0", "-1")
    # Expected: [three, four, five]

    send(sock, "LPOP", "pop_list", "1")
    # Expected: (ARRAY, [three])

    send(sock, "LRANGE", "pop_list", "0", "-1")
    # Expected: [four, five]

    # Count > length
    send(sock, "LPOP", "pop_list", "100")
    # Expected: (ARRAY, [four, five])

    send(sock, "LRANGE", "pop_list", "0", "-1")
    # Expected: []   (empty)

    # Missing list with count
    send(sock, "LPOP", "missing_with_count", "5")
    # Expected: (ARRAY, [])

    # Count = 0
    send(sock, "RPUSH", "zero_list", "a", "b")
    send(sock, "LPOP", "zero_list", "0")
    # Expected: (ARRAY, [])
    send(sock, "LRANGE", "zero_list", "0", "-1")
    # Expected: [a, b]   (unchanged)

    # Errors
    send(sock, "LPOP", "list", "-1")
    # Expected: error (negative)

    send(sock, "LPOP", "list", "abc")
    # Expected: error (not integer)

    send(sock, "LPOP")
    # Expected: error (no args)

    send(sock, "LPOP", "k", "2", "extra")
    # Expected: error (too many args)
    
    # ---------- TYPE ----------
    send(sock, "SET", "type_test", "hello")
    # +OK

    send(sock, "TYPE", "type_test")
    # ("SIMPLE", "string")

    send(sock, "TYPE", "missing")
    # ("SIMPLE", "none")

    send(sock, "RPUSH", "type_list", "a", "b")
    # :2

    send(sock, "TYPE", "type_list")
    # ("SIMPLE", "list")

    # Expired key
    send(sock, "SET", "type_exp", "x", "PX", "100")
    send(sock, "TYPE", "type_exp")
    # ("SIMPLE", "string")   — still valid

    time.sleep(0.2)
    send(sock, "TYPE", "type_exp")
    # ("SIMPLE", "none")     — expired

    # Errors
    send(sock, "TYPE")
    # ERROR

    send(sock, "TYPE", "k1", "k2")
    # ERROR
    
    # ---------- XADD / TYPE ----------

    # Create stream
    send(sock, "XADD", "stream_key", "0-1", "foo", "bar")
    # Expected: (BULK, "0-1")

    send(sock, "TYPE", "stream_key")
    # Expected: (SIMPLE, "stream")

    # Multiple entries
    send(sock, "XADD", "stream_key", "0-2", "temp", "36", "humidity", "95")
    # Expected: (BULK, "0-2")

    send(sock, "XADD", "stream_key", "0-3", "x", "y")
    # Expected: (BULK, "0-3")

    send(sock, "TYPE", "stream_key")
    # Expected: (SIMPLE, "stream")

    # Long ID
    send(sock, "XADD", "other_stream", "1526919030474-0", "temperature", "36")
    # Expected: (BULK, "1526919030474-0")

    send(sock, "TYPE", "other_stream")
    # Expected: (SIMPLE, "stream")

    # Errors
    send(sock, "XADD", "stream", "0-4", "field")
    # Expected: error (odd number of fields)

    send(sock, "XADD", "stream", "0-4")
    # Expected: error (too few args)

    send(sock, "XADD", "stream")
    # Expected: error

    send(sock, "XADD")
    # Expected: error
    
    # Setup
    # (ensure stream doesn't exist — flush or use new key)

    # Test 1: Empty stream, time=0
    send(sock, "XADD", "s1", "0-*", "foo", "bar")
    # Expected: (BULK, "0-1")

    # Test 2: Empty stream, time=5
    send(sock, "XADD", "s2", "5-*", "foo", "bar")
    # Expected: (BULK, "5-0")

    # Test 3: Same time, increment seq
    send(sock, "XADD", "s2", "5-*", "bar", "baz")
    # Expected: (BULK, "5-1")

    # Test 4: Again
    send(sock, "XADD", "s2", "5-*", "x", "y")
    # Expected: (BULK, "5-2")

    # Test 5: New bigger time
    send(sock, "XADD", "s2", "10-*", "a", "b")
    # Expected: (BULK, "10-0")

    # Test 6: Invalid — smaller time
    send(sock, "XADD", "s2", "3-*", "c", "d")
    # Expected: error "equal or smaller"

    # Test 7: Same time as last, seq +1
    send(sock, "XADD", "s2", "10-*", "e", "f")
    # Expected: (BULK, "10-1")

    # Test 8: Explicit ID still works
    send(sock, "XADD", "s2", "15-5", "g", "h")
    # Expected: (BULK, "15-5")

    # Test 9: Auto-seq after explicit
    send(sock, "XADD", "s2", "15-*", "i", "j")
    # Expected: (BULK, "15-6")  (last time=15, seq=5, next=6)

    # Test 10: time=0 after 0-1
    send(sock, "XADD", "s1", "0-*", "a", "b")
    # Expected: (BULK, "0-2")  (last 0-1, next 0-2)

    # Test 11: Odd fields still error
    send(sock, "XADD", "s3", "1-*", "field")
    # Expected: error

    # Test 12: Invalid format
    send(sock, "XADD", "s3", "abc-*", "a", "b")
    # Expected: error "Invalid stream ID"

    # Test 1: Empty stream, auto ID
    send(sock, "XADD", "stream1", "*", "foo", "bar")
    # Expected: bulk string like "1735000000000-0"
    # Can't check exact value (time-dependent), but should end with "-0"

    # Test 2: Another auto ID (later)
    time.sleep(0.002)   # 2ms
    send(sock, "XADD", "stream1", "*", "bar", "baz")
    # Expected: bulk string ending with "-0", time larger

    # Test 3: Mixed — auto, then explicit, then auto
    send(sock, "XADD", "stream2", "*", "a", "b")       # auto
    send(sock, "XADD", "stream2", "9999999999999-0", "c", "d")  # explicit future
    send(sock, "XADD", "stream2", "*", "e", "f")       # auto — clock skew
    # Expected: "9999999999999-1"  (because now < 9999999999999)

    # Test 4: Auto after 5-* (previous stage)
    send(sock, "XADD", "stream3", "5-*", "x", "y")     # → "5-0"
    send(sock, "XADD", "stream3", "*", "a", "b")       # → now-0 (now >> 5)
    # Expected: "now-0" (current time)

    # Test 5: Auto after 5-5
    send(sock, "XADD", "stream3", "5-5", "c", "d")     # → "5-5"
    send(sock, "XADD", "stream3", "*", "e", "f")       # → now-0
    # Expected: "now-0"
            
    # Setup
    send(sock, "XADD", "xr_stream", "0-1", "foo", "bar")
    send(sock, "XADD", "xr_stream", "0-2", "bar", "baz")
    send(sock, "XADD", "xr_stream", "0-3", "baz", "foo")

    # Full range
    send(sock, "XRANGE", "xr_stream", "0-1", "0-3")
    # Expected: [[0-1, [foo, bar]], [0-2, [bar, baz]], [0-3, [baz, foo]]]

    # Partial range
    send(sock, "XRANGE", "xr_stream", "0-2", "0-3")
    # Expected: [[0-2, [bar, baz]], [0-3, [baz, foo]]]

    # Exact match
    send(sock, "XRANGE", "xr_stream", "0-2", "0-2")
    # Expected: [[0-2, [bar, baz]]]

    # No match
    send(sock, "XRANGE", "xr_stream", "5-0", "10-0")
    # Expected: []

    # Partial IDs
    send(sock, "XRANGE", "xr_stream", "0", "0")
    # Expected: all 3 entries

    send(sock, "XRANGE", "xr_stream", "0-2", "0")
    # Expected: entries 0-2 and 0-3

    # Missing stream
    send(sock, "XRANGE", "nonexistent", "0-0", "0-0")
    # Expected: []

    # Errors
    send(sock, "XRANGE", "xr_stream")                  # no start/end
    send(sock, "XRANGE", "xr_stream", "0-1")           # no end
    send(sock, "XRANGE", "xr_stream", "abc", "0-1")    # invalid start
    send(sock, "XRANGE", "xr_stream", "0-1", "abc")    # invalid end
        # Setup
    send(sock, "XADD", "xr", "0-1", "foo", "bar")
    send(sock, "XADD", "xr", "0-2", "bar", "baz")
    send(sock, "XADD", "xr", "0-3", "baz", "foo")

    # From start to 0-2
    send(sock, "XRANGE", "xr", "-", "0-2")
    # Expected: [[0-1, ...], [0-2, ...]]

    # From start to end
    send(sock, "XRANGE", "xr", "-", "0-3")
    # Expected: all 3 entries

    # From start to 0-1
    send(sock, "XRANGE", "xr", "-", "0-1")
    # Expected: [[0-1, ...]]

    # From start to missing
    send(sock, "XRANGE", "xr", "-", "0")
    # Expected: all 3 entries (end "0" → (0, MAX))

    # Empty stream
    send(sock, "XRANGE", "missing", "-", "0-5")
    # Expected: []

    # From start, exact single entry
    send(sock, "XRANGE", "xr", "-", "0-1")
    # Expected: [[0-1, ["foo", "bar"]]]
    # Setup
        
    send(sock, "XADD", "xr", "0-1", "foo", "bar")
    send(sock, "XADD", "xr", "0-2", "bar", "baz")
    send(sock, "XADD", "xr", "0-3", "baz", "foo")

    # From 0-2 to end
    send(sock, "XRANGE", "xr", "0-2", "+")
    # Expected: [[0-2, ...], [0-3, ...]]

    # From 0-1 to end
    send(sock, "XRANGE", "xr", "0-1", "+")
    # Expected: all 3 entries

    # From start to end (full stream)
    send(sock, "XRANGE", "xr", "-", "+")
    # Expected: all 3 entries

    # From start to start (single entry via + end but start = end)
    send(sock, "XRANGE", "xr", "0-2", "+")
    # Expected: [[0-2, ...], [0-3, ...]]

    # From after end (no results)
    send(sock, "XRANGE", "xr", "5-0", "+")
    # Expected: []

    # Missing stream
    send(sock, "XRANGE", "missing", "0-0", "+")
    # Expected: []

    # Full stream, missing
    send(sock, "XRANGE", "missing", "-", "+")
    # Expected: []

    # Partial start with + end
    send(sock, "XRANGE", "xr", "0", "+")
    # Expected: all 3 entries (start "0" → (0, 0))
    
    # Setup
    send(sock, "XADD", "xr", "0-1", "foo", "bar")
    send(sock, "XADD", "xr", "0-2", "bar", "baz")
    send(sock, "XADD", "xr", "0-3", "baz", "foo")

    # From beginning
    send(sock, "XREAD", "STREAMS", "xr", "0-0")
    # Expected: [["xr", [["0-1", ...], ["0-2", ...], ["0-3", ...]]]]

    # Exclusive — skip first
    send(sock, "XREAD", "STREAMS", "xr", "0-1")
    # Expected: [["xr", [["0-2", ...], ["0-3", ...]]]]

    # Skip two
    send(sock, "XREAD", "STREAMS", "xr", "0-2")
    # Expected: [["xr", [["0-3", ...]]]]

    # Skip all
    send(sock, "XREAD", "STREAMS", "xr", "0-3")
    # Expected: (nil)  ← null array

    # Way past
    send(sock, "XREAD", "STREAMS", "xr", "999-0")
    # Expected: (nil)

    # Missing stream
    send(sock, "XREAD", "STREAMS", "missing", "0-0")
    # Expected: (nil)

    # Case-insensitive STREAMS keyword
    send(sock, "XREAD", "streams", "xr", "0-0")
    # Expected: works (case-insensitive)

    # Errors
    send(sock, "XREAD")                         # no args
    send(sock, "XREAD", "STREAMS")               # missing key/id
    send(sock, "XREAD", "STREAMS", "xr")         # missing id
    send(sock, "XREAD", "WRONG", "xr", "0-0")    # wrong keyword
    send(sock, "XREAD", "STREAMS", "xr", "abc")  # invalid 

    # ---------- INCR tests ----------
    run_incr_tests(host, port)

    # ---------- XREAD BLOCK concurrency tests ----------
    run_blocking_xread_tests(host, port)

    # ---------- MULTI stage 1 tests ----------
    run_multi_stage1_tests(host, port)

    sock.close()


def run_incr_tests(host, port) -> None:
        """INCR stage 1 — key exists & numeric."""
        prefix = f"incr_test_{time.time_ns()}"

        # ---- Test 1: SET foo 41 → INCR foo → :42 ----
        print("\n=== INCR Test 1: Basic increment ===")
        key = f"{prefix}_foo"
        print("BASIC:", run_command(host, port, "SET", key, "41"))
        print("INCR:", run_command(host, port, "INCR", key))
        print("INCR:", run_command(host, port, "INCR", key))
        print("GET:", run_command(host, port, "GET", key))

        # ---- Test 2: Zero → 1 ----
        print("\n=== INCR Test 2: Zero value ===")
        key2 = f"{prefix}_zero"
        run_command(host, port, "SET", key2, "0")
        print("INCR:", run_command(host, port, "INCR", key2))

        # ---- Test 3: Negative value ----
        print("\n=== INCR Test 3: Negative value ===")
        key3 = f"{prefix}_neg"
        run_command(host, port, "SET", key3, "-5")
        print("INCR:", run_command(host, port, "INCR", key3))

        # ---- Test 4: Large value ----
        print("\n=== INCR Test 4: Large value ===")
        key4 = f"{prefix}_big"
        run_command(host, port, "SET", key4, "2147483647")
        print("INCR:", run_command(host, port, "INCR", key4))

        # ---- Test 5: Expiry preserve (extra safety) ----
        print("\n=== INCR Test 5: Expiry preserve ===")
        key5 = f"{prefix}_exp"
        run_command(host, port, "SET", key5, "10", "PX", "60000")
        print("INCR:", run_command(host, port, "INCR", key5))
        ttl_resp = run_command(host, port, "TTL", key5)
        print("TTL:", ttl_resp)
        # Expect INTEGER ~59 — agar -1 aaya to expiry drop bug

        # ---- Test 6: Wrong arity ----
        print("\n=== INCR Test 6: Errors ===")
        print("INCR arity:", run_command(host, port, "INCR"))
        print("INCR arity:", run_command(host, port, "INCR", "k1", "k2"))

        # ---- Test 7: Concurrent INCR (thread safety) ----
        print("\n=== INCR Test 7: Concurrent (2 threads × 100) ===")
        ctr = f"{prefix}_ctr"
        run_command(host, port, "SET", ctr, "0")

        def incr_worker(name, n):
            with socket.create_connection((host, port), timeout=5) as cs:
                for _ in range(n):
                    cs.sendall(encode_resp("INCR", ctr))
                    decode_resp(cs)

        threads = [threading.Thread(target=incr_worker, args=(f"T{i}", 100)) for i in range(2)]
        for t in threads: t.start()
        for t in threads: t.join()
        final = run_command(host, port, "GET", ctr)
        print(f"Final GET {ctr} -> {final}   (expect BULK '200')")
def run_multi_stage1_tests(host, port):
    """MULTI stage 1 — +OK only."""
    with socket.create_connection((host, port), timeout=5) as sock_multi:
        print("\n=== MULTI Test 1: Basic MULTI → +OK ===")
        send(sock_multi, "MULTI")                    # ('SIMPLE', 'OK')

        print("\n=== MULTI Test 2: MULTI with args ===")
        send(sock_multi, "MULTI", "foo")             # ('ERROR', "ERR wrong number of arguments for 'multi' command")

        print("\n=== MULTI Test 3: Per-connection isolation ===")
        send(sock_multi, "MULTI")                    # Client A: +OK
        with socket.create_connection((host, port), timeout=5) as sock_b:
            sock_b.sendall(encode_resp("PING"))
            print(f"[B] PING -> {decode_resp(sock_b)}")   # ('SIMPLE', 'PONG')

        print("\n=== MULTI Test 4: Regression ===")
        send(sock_multi, "PING")                     # ('SIMPLE', 'PONG')
        send(sock_multi, "ECHO", "hi")               # ('BULK', 'hi')
        send(sock_multi, "SET", "k_multi", "v")      # ('SIMPLE', 'OK')
        send(sock_multi, "GET", "k_multi")           # ('BULK', 'v')
def run_exec_stage1_tests(host, port):
    """EXEC stage 1 — EXEC without MULTI → error."""
    print("\n=== EXEC Test 1: EXEC without MULTI ===")
    with socket.create_connection((host, port), timeout=5) as sock_exec:
        send(sock_exec, "EXEC")                    # ('ERROR', 'ERR EXEC without MULTI')

    print("\n=== EXEC Test 2: Regression — MULTI → +OK ===")
    with socket.create_connection((host, port), timeout=5) as sock_exec_multi:
        send(sock_exec_multi, "MULTI")             # ('SIMPLE', 'OK')

    print("\n=== EXEC Test 3: EXEC with args ===")
    with socket.create_connection((host, port), timeout=5) as sock_exec_args:
        send(sock_exec_args, "EXEC", "foo")        # ('ERROR', "ERR wrong number...")


def run_exec_stage2_tests(host, port):
    """EXEC stage 2 — empty transaction → *0."""
    with socket.create_connection((host, port), timeout=5) as sock_exec2:
        print("\n=== EXEC Stage2 Test 1: MULTI → EXEC (empty) ===")
        send(sock_exec2, "MULTI")                  # ('SIMPLE', 'OK')
        send(sock_exec2, "EXEC")                   # ('ARRAY', [])  ← empty array

        print("\n=== EXEC Stage2 Test 2: EXEC after reset → error ===")
        send(sock_exec2, "EXEC")                   # ('ERROR', 'ERR EXEC without MULTI')

        print("\n=== EXEC Stage2 Test 3: Second empty transaction ===")
        send(sock_exec2, "MULTI")                  # ('SIMPLE', 'OK')
        send(sock_exec2, "EXEC")                   # ('ARRAY', [])

        print("\n=== EXEC Stage2 Test 4: Regression — stage 1 ===")
        send(sock_exec2, "EXEC")                   # ('ERROR', 'ERR EXEC without MULTI')
def run_multi_stage2_tests(host, port):
    """MULTI stage 2 — queueing (+QUEUED)."""
    prefix = f"multi2_{time.time_ns()}"
    key = f"{prefix}_foo"

    print("\n=== MULTI Stage2 Test 1: Queue SET/INCR/GET ===")
    send(sock_m2, "MULTI")                       # ('SIMPLE', 'OK')
    send(sock_m2, "SET", key, "41")              # ('SIMPLE', 'QUEUED')
    send(sock_m2, "INCR", key)                   # ('SIMPLE', 'QUEUED')
    send(sock_m2, "GET", key)                    # ('SIMPLE', 'QUEUED')

    # Verify: key exist nahi karti (alag connection se)
    with socket.create_connection((host, port), timeout=5) as s:
        s.sendall(encode_resp("GET", key))
        print(f"[other conn] GET {key} -> {decode_resp(s)}")   # ('NULL', None) — execute nahi hua

    send(sock_m2, "EXEC")                        # ('ARRAY', [])  ← stage 2

    # Verify: EXEC ke baad bhi key exist nahi karti
    with socket.create_connection((host, port), timeout=5) as s:
        s.sendall(encode_resp("GET", key))
        print(f"[other conn after EXEC] GET {key} -> {decode_resp(s)}")   # ('NULL', None)

    print("\n=== MULTI Stage2 Test 2: Nested MULTI ===")
    send(sock_m2, "MULTI")                       # ('SIMPLE', 'OK')
    send(sock_m2, "MULTI")                       # ('ERROR', 'ERR MULTI calls can not be nested')
    send(sock_m2, "EXEC")                        # ('ARRAY', [])

    print("\n=== MULTI Stage2 Test 3: Unknown command queued too ===")
    send(sock_m2, "MULTI")
    send(sock_m2, "FOOBAR")                      # ('SIMPLE', 'QUEUED')  — unknown bhi queue hota hai
    send(sock_m2, "EXEC")                        # ('ARRAY', [])

    print("\n=== MULTI Stage2 Test 4: Regression — normal commands ===")
    send(sock_m2, "PING")                        # ('SIMPLE', 'PONG')
    send(sock_m2, "SET", f"{prefix}_k", "v")     # ('SIMPLE', 'OK')
    send(sock_m2, "GET", f"{prefix}_k")          # ('BULK', 'v')
def run_exec_stage3_tests(host, port):
    """EXEC stage 3 — execute queued commands, return array."""
    prefix = f"exec3_{time.time_ns()}"
    key = f"{prefix}_foo"

    print("\n=== EXEC Stage3 Test 1: SET + INCR ===")
    send(sock_e3, "MULTI")
    send(sock_e3, "SET", key, "41")
    send(sock_e3, "INCR", key)
    send(sock_e3, "EXEC")                 # ('ARRAY', [('SIMPLE','OK'), ('INTEGER',42)])

    with socket.create_connection((host, port), timeout=5) as s:
        s.sendall(encode_resp("GET", key))
        print(f"[verify] GET {key} -> {decode_resp(s)}")   # ('BULK', '42')

    print("\n=== EXEC Stage3 Test 2: Empty transaction ===")
    send(sock_e3, "MULTI")
    send(sock_e3, "EXEC")                 # ('ARRAY', [])

    print("\n=== EXEC Stage3 Test 3: Order matters ===")
    key2 = f"{prefix}_order"
    send(sock_e3, "MULTI")
    send(sock_e3, "GET", key2)            # QUEUED — nil expect
    send(sock_e3, "SET", key2, "hello")   # QUEUED
    send(sock_e3, "GET", key2)            # QUEUED — "hello" expect
    send(sock_e3, "EXEC")                 # ('ARRAY', [('NULL',None), ('SIMPLE','OK'), ('BULK','hello')])

    print("\n=== EXEC Stage3 Test 4: Error inside transaction ===")
    key3 = f"{prefix}_nonnum"
    send(sock_e3, "SET", key3, "xyz")
    send(sock_e3, "MULTI")
    send(sock_e3, "INCR", key3)           # QUEUED
    send(sock_e3, "EXEC")                 # ('ARRAY', [('ERROR', 'ERR value is not an integer or out of range')])

    print("\n=== EXEC Stage3 Test 5: Regression — EXEC reset ===")
    send(sock_e3, "EXEC")                 # ('ERROR', 'ERR EXEC without MULTI')
    send(sock_e3, "PING")                 # ('SIMPLE', 'PONG')
def run_discard_tests(host, port):
    """DISCARD — abort transaction."""
    prefix = f"discard_{time.time_ns()}"
    key = f"{prefix}_foo"

    print("\n=== DISCARD Test 1: MULTI → SET → DISCARD → EXEC fails ===")
    send(sock_d, "MULTI")                       # ('SIMPLE', 'OK')
    send(sock_d, "SET", key, "41")              # ('SIMPLE', 'QUEUED')
    send(sock_d, "DISCARD")                     # ('SIMPLE', 'OK')
    # ab EXEC without MULTI error dega
    send(sock_d, "EXEC")                        # ('ERROR', 'ERR EXEC without MULTI')
    # foo exist nahi karta
    with socket.create_connection((host, port), timeout=5) as s:
        s.sendall(encode_resp("GET", key))
        print(f"[verify] GET {key} -> {decode_resp(s)}")   # ('NULL', None)

    print("\n=== DISCARD Test 2: DISCARD without MULTI ===")
    send(sock_d, "DISCARD")                     # ('ERROR', 'ERR DISCARD without MULTI')

    print("\n=== DISCARD Test 3: DISCARD with args ===")
    with socket.create_connection((host, port), timeout=5) as s:
        s.sendall(encode_resp("DISCARD", "foo"))
        print(f"[args] DISCARD foo -> {decode_resp(s)}")   # ('ERROR', "ERR wrong number of arguments...")

    print("\n=== DISCARD Test 4: Fresh transaction after DISCARD ===")
    key2 = f"{prefix}_bar"
    send(sock_d, "MULTI")                       # ('SIMPLE', 'OK')
    send(sock_d, "SET", key2, "99")             # ('SIMPLE', 'QUEUED')
    send(sock_d, "DISCARD")                     # ('SIMPLE', 'OK')
    send(sock_d, "MULTI")                       # ('SIMPLE', 'OK')
    send(sock_d, "SET", key2, "100")            # ('SIMPLE', 'QUEUED')
    send(sock_d, "EXEC")                        # ('ARRAY', [('SIMPLE', 'OK')])
    # verify bar = 100 (foo ka stale SET nahi execute hua)
    with socket.create_connection((host, port), timeout=5) as s:
        s.sendall(encode_resp("GET", key2))
        print(f"[verify] GET {key2} -> {decode_resp(s)}")   # ('BULK', '100')

    print("\n=== DISCARD Test 5: Regression — EXEC empty still works ===")
    send(sock_d, "MULTI")
    send(sock_d, "EXEC")                        # ('ARRAY', [])
def run_tx_failure_tests(host, port):
    """Transaction failures — error array mein, baaki commands execute."""
    prefix = f"txfail_{time.time_ns()}"

    print("\n=== TX Fail Test 1: INCR error, baaki commands execute ===")
    foo = f"{prefix}_foo"
    bar = f"{prefix}_bar"
    send(sock_txf, "MULTI")                       # +OK
    send(sock_txf, "SET", foo, "xyz")             # +QUEUED
    send(sock_txf, "INCR", foo)                   # +QUEUED (queue time pe validate nahi)
    send(sock_txf, "SET", bar, "7")               # +QUEUED
    send(sock_txf, "EXEC")
    # Expect: ('ARRAY', [('SIMPLE','OK'), ('ERROR','ERR value is not an integer or out of range'), ('SIMPLE','OK')])

    # Verify: foo unchanged, bar set
    with socket.create_connection((host, port), timeout=5) as s:
        s.sendall(encode_resp("GET", foo))
        print(f"[verify] GET {foo} -> {decode_resp(s)}")   # ('BULK', 'xyz')
    with socket.create_connection((host, port), timeout=5) as s:
        s.sendall(encode_resp("GET", bar))
        print(f"[verify] GET {bar} -> {decode_resp(s)}")   # ('BULK', '7')

    print("\n=== TX Fail Test 2: Sab commands error ===")
    k1 = f"{prefix}_k1"
    k2 = f"{prefix}_k2"
    send(sock_txf, "SET", k1, "abc")              # normal OK
    send(sock_txf, "SET", k2, "def")              # normal OK
    send(sock_txf, "MULTI")
    send(sock_txf, "INCR", k1)                    # +QUEUED
    send(sock_txf, "INCR", k2)                    # +QUEUED
    send(sock_txf, "EXEC")
    # Expect: ('ARRAY', [('ERROR', 'ERR value is not an integer or out of range'),
    #                     ('ERROR', 'ERR value is not an integer or out of range')])

    print("\n=== TX Fail Test 3: Error pehle, success baad mein ===")
    k3 = f"{prefix}_k3"
    k4 = f"{prefix}_k4"
    send(sock_txf, "SET", k3, "notnum")
    send(sock_txf, "MULTI")
    send(sock_txf, "INCR", k3)                    # +QUEUED (error expect)
    send(sock_txf, "SET", k4, "ok")               # +QUEUED (success expect)
    send(sock_txf, "EXEC")
    # Expect: ('ARRAY', [('ERROR', ...), ('SIMPLE', 'OK')])
    with socket.create_connection((host, port), timeout=5) as s:
        s.sendall(encode_resp("GET", k4))
        print(f"[verify] GET {k4} -> {decode_resp(s)}")   # ('BULK', 'ok')

    print("\n=== TX Fail Test 4: Unknown command in transaction ===")
    send(sock_txf, "MULTI")
    send(sock_txf, "FOOBAR")                      # +QUEUED (unknown bhi queue hota hai)
    send(sock_txf, "SET", f"{prefix}_after", "ok")  # +QUEUED
    send(sock_txf, "EXEC")
    # Expect: ('ARRAY', [('ERROR', 'ERR unknown command'), ('SIMPLE', 'OK')])

    print("\n=== TX Fail Test 5: Error ke baad EXEC reset ===")
    send(sock_txf, "EXEC")                        # ('ERROR', 'ERR EXEC without MULTI')
    send(sock_txf, "PING")                        # ('SIMPLE', 'PONG')
def run_watch_stage1_tests(host, port):
    """WATCH stage 1 — +OK only."""
    print("\n=== WATCH Test 1: Basic WATCH → +OK ===")
    send(sock_w, "WATCH", "mykey")               # ('SIMPLE', 'OK')

    print("\n=== WATCH Test 2: Multiple keys ===")
    send(sock_w, "WATCH", "k1", "k2", "k3")      # ('SIMPLE', 'OK')

    print("\n=== WATCH Test 3: No args → error ===")
    send(sock_w, "WATCH")                        # ('ERROR', "ERR wrong number of arguments for 'watch' command")

    print("\n=== WATCH Test 4: WATCH inside MULTI → error ===")
    send(sock_w, "MULTI")                        # ('SIMPLE', 'OK')
    send(sock_w, "WATCH", "key")                 # ('ERROR', 'ERR WATCH inside MULTI is not allowed')
    send(sock_w, "EXEC")                         # ('ARRAY', [])

    print("\n=== WATCH Test 5: Regression — MULTI/EXEC still work ===")
    key = f"watch_reg_{time.time_ns()}"
    send(sock_w, "MULTI")
    send(sock_w, "SET", key, "41")
    send(sock_w, "INCR", key)
    send(sock_w, "EXEC")      
def run_watch_exec_tests(host, port):
    """WATCH + EXEC — optimistic locking."""
    prefix = f"wexec_{time.time_ns()}"
    foo = f"{prefix}_foo"
    bar = f"{prefix}_bar"

    print("\n=== WATCH+EXEC Test 1: Watched key modified → abort ===")
    # Setup
    send(sock_we, "SET", foo, "100")             # +OK

    sock_a = socket.create_connection((host, port), timeout=5)
    sock_b = socket.create_connection((host, port), timeout=5)

    # Client A: WATCH foo → MULTI → SET bar 300
    send(sock_a, "WATCH", foo)                   # +OK
    send(sock_a, "MULTI")                        # +OK
    send(sock_a, "SET", bar, "300")              # +QUEUED

    # Client B: SET foo 999 (modify watched key)
    send(sock_b, "SET", foo, "999")              # +OK

    # Client A: EXEC → *-1 (abort)
    send(sock_a, "EXEC")                         # ('NULL_ARRAY', None)

    # Verify: bar exist nahi karta (discarded)
    with socket.create_connection((host, port), timeout=5) as s:
        s.sendall(encode_resp("GET", bar))
        print(f"[verify] GET {bar} -> {decode_resp(s)}")   # ('NULL', None)
    # Verify: foo = 999 (B ka SET)
    with socket.create_connection((host, port), timeout=5) as s:
        s.sendall(encode_resp("GET", foo))
        print(f"[verify] GET {foo} -> {decode_resp(s)}")   # ('BULK', '999')

    print("\n=== WATCH+EXEC Test 2: No modification → normal execute ===")
    foo2 = f"{prefix}_foo2"
    bar2 = f"{prefix}_bar2"
    send(sock_we, "SET", foo2, "100")

    sock_a2 = socket.create_connection((host, port), timeout=5)
    send(sock_a2, "WATCH", foo2)                 # +OK
    send(sock_a2, "MULTI")                       # +OK
    send(sock_a2, "SET", bar2, "300")            # +QUEUED
    send(sock_a2, "EXEC")                        # ('ARRAY', [('SIMPLE', 'OK')])

    with socket.create_connection((host, port), timeout=5) as s:
        s.sendall(encode_resp("GET", bar2))
        print(f"[verify] GET {bar2} -> {decode_resp(s)}")   # ('BULK', '300')

    print("\n=== WATCH+EXEC Test 3: WATCH → EXEC without modify ===")
    foo3 = f"{prefix}_foo3"
    send(sock_we, "SET", foo3, "1")
    sock_a3 = socket.create_connection((host, port), timeout=5)
    send(sock_a3, "WATCH", foo3)                 # +OK
    send(sock_a3, "MULTI")                       # +OK
    send(sock_a3, "INCR", foo3)                  # +QUEUED
    send(sock_a3, "EXEC")                        # ('ARRAY', [('INTEGER', 2)])

    print("\n=== WATCH+EXEC Test 4: After EXEC, watch cleared ===")
    send(sock_a3, "MULTI")                       # +OK
    send(sock_a3, "SET", f"{prefix}_x", "1")     # +QUEUED
    # B modifies foo3 — A ka watch clear ho gaya, abort nahi hoga
    send(sock_we, "SET", foo3, "999")            # +OK
    send(sock_a3, "EXEC")                        # ('ARRAY', [('SIMPLE', 'OK')]) — no abort

    print("\n=== WATCH+EXEC Test 5: DISCARD clears watch ===")
    foo5 = f"{prefix}_foo5"
    send(sock_we, "SET", foo5, "1")
    sock_a5 = socket.create_connection((host, port), timeout=5)
    send(sock_a5, "WATCH", foo5)                 # +OK
    send(sock_a5, "MULTI")                       # +OK
    send(sock_a5, "DISCARD")                     # +OK (watch clear)
    # B modifies foo5
    send(sock_we, "SET", foo5, "999")            # +OK
    send(sock_a5, "MULTI")                       # +OK
    send(sock_a5, "SET", f"{prefix}_y", "1")     # +QUEUED
    send(sock_a5, "EXEC")                        # ('ARRAY', [('SIMPLE', 'OK')]) — no abort

    sock_a.close(); sock_b.close()
    sock_a2.close(); sock_a3.close(); sock_a5.close()
def run_watch_multi_keys_tests(host, port):
    """WATCH multiple keys — any modify → abort."""
    prefix = f"wmk_{time.time_ns()}"
    foo = f"{prefix}_foo"
    bar = f"{prefix}_bar"
    baz = f"{prefix}_baz"

    # Setup
    send(sock_wmk, "SET", foo, "100")
    send(sock_wmk, "SET", bar, "200")
    send(sock_wmk, "SET", baz, "300")

    print("\n=== WATCH Multi-Key Test 1: bar modify → abort ===")
    sock_a = socket.create_connection((host, port), timeout=5)
    sock_b = socket.create_connection((host, port), timeout=5)

    send(sock_a, "WATCH", foo, bar, baz)         # +OK
    send(sock_b, "SET", bar, "999")              # +OK — bar modify
    send(sock_a, "MULTI")                        # +OK
    send(sock_a, "SET", foo, "400")              # +QUEUED
    send(sock_a, "EXEC")                         # ('NULL_ARRAY', None) — abort

    with socket.create_connection((host, port), timeout=5) as s:
        s.sendall(encode_resp("GET", foo))
        print(f"[verify] GET {foo} -> {decode_resp(s)}")   # ('BULK', '100') — unchanged

    print("\n=== WATCH Multi-Key Test 2: foo modify → abort ===")
    sock_a2 = socket.create_connection((host, port), timeout=5)
    sock_b2 = socket.create_connection((host, port), timeout=5)
    send(sock_a2, "WATCH", foo, bar)             # +OK
    send(sock_b2, "SET", foo, "555")             # +OK — foo modify
    send(sock_a2, "MULTI")                       # +OK
    send(sock_a2, "SET", bar, "888")             # +QUEUED
    send(sock_a2, "EXEC")                        # ('NULL_ARRAY', None)

    print("\n=== WATCH Multi-Key Test 3: baz modify → abort ===")
    sock_a3 = socket.create_connection((host, port), timeout=5)
    sock_b3 = socket.create_connection((host, port), timeout=5)
    send(sock_a3, "WATCH", foo, bar, baz)        # +OK
    send(sock_b3, "SET", baz, "777")             # +OK — baz modify
    send(sock_a3, "MULTI")                       # +OK
    send(sock_a3, "SET", foo, "1")               # +QUEUED
    send(sock_a3, "EXEC")                        # ('NULL_ARRAY', None)

    print("\n=== WATCH Multi-Key Test 4: No modify → normal execute ===")
    sock_a4 = socket.create_connection((host, port), timeout=5)
    send(sock_a4, "WATCH", foo, bar, baz)        # +OK
    send(sock_a4, "MULTI")                       # +OK
    send(sock_a4, "SET", f"{prefix}_qux", "1")   # +QUEUED
    send(sock_a4, "EXEC")                        # ('ARRAY', [('SIMPLE', 'OK')])

    print("\n=== WATCH Multi-Key Test 5: WATCH twice (different keys) ===")
    sock_a5 = socket.create_connection((host, port), timeout=5)
    sock_b5 = socket.create_connection((host, port), timeout=5)
    send(sock_a5, "WATCH", foo)                  # +OK
    send(sock_a5, "WATCH", bar)                  # +OK — bar bhi watch
    send(sock_b5, "SET", bar, "12345")           # +OK — bar modify
    send(sock_a5, "MULTI")                       # +OK
    send(sock_a5, "SET", baz, "2")               # +QUEUED
    send(sock_a5, "EXEC")                        # ('NULL_ARRAY', None) — abort

    for s in [sock_a, sock_b, sock_a2, sock_b2, sock_a3, sock_b3, sock_a4, sock_a5, sock_b5]:
        s.close()
def run_watch_nonexistent_tests(host, port):
    """WATCH non-existent keys — create → abort."""
    prefix = f"wne_{time.time_ns()}"
    foo = f"{prefix}_foo"
    bar = f"{prefix}_bar"

    print("\n=== WATCH Non-Existent Test 1: Missing key → SET → abort ===")
    sock_a = socket.create_connection((host, port), timeout=5)
    sock_b = socket.create_connection((host, port), timeout=5)

    send(sock_a, "WATCH", foo)                    # +OK (foo missing, version 0)
    send(sock_b, "SET", foo, "300")               # +OK (foo create, version 1)
    send(sock_a, "MULTI")                         # +OK
    send(sock_a, "SET", bar, "500")               # +QUEUED
    send(sock_a, "EXEC")                          # ('NULL_ARRAY', None) — abort

    with socket.create_connection((host, port), timeout=5) as s:
        s.sendall(encode_resp("GET", bar))
        print(f"[verify] GET {bar} -> {decode_resp(s)}")   # ('NULL', None) — discarded

    print("\n=== WATCH Non-Existent Test 2: Missing key → no create → normal execute ===")
    foo2 = f"{prefix}_foo2"
    bar2 = f"{prefix}_bar2"
    sock_a2 = socket.create_connection((host, port), timeout=5)
    send(sock_a2, "WATCH", foo2)                  # +OK (missing)
    send(sock_a2, "MULTI")                        # +OK
    send(sock_a2, "SET", bar2, "500")             # +QUEUED
    send(sock_a2, "EXEC")                         # ('ARRAY', [('SIMPLE', 'OK')]) — no abort

    with socket.create_connection((host, port), timeout=5) as s:
        s.sendall(encode_resp("GET", bar2))
        print(f"[verify] GET {bar2} -> {decode_resp(s)}")   # ('BULK', '500')

    print("\n=== WATCH Non-Existent Test 3: Missing key → INCR creates → abort ===")
    foo3 = f"{prefix}_foo3"
    sock_a3 = socket.create_connection((host, port), timeout=5)
    sock_b3 = socket.create_connection((host, port), timeout=5)
    send(sock_a3, "WATCH", foo3)                  # +OK (missing)
    send(sock_b3, "INCR", foo3)                   # :1 (create, version 1)
    send(sock_a3, "MULTI")                        # +OK
    send(sock_a3, "SET", bar3 := f"{prefix}_bar3", "500")  # +QUEUED
    send(sock_a3, "EXEC")                         # ('NULL_ARRAY', None) — abort

    print("\n=== WATCH Non-Existent Test 4: Missing key → RPUSH creates → abort ===")
    foo4 = f"{prefix}_foo4"
    sock_a4 = socket.create_connection((host, port), timeout=5)
    sock_b4 = socket.create_connection((host, port), timeout=5)
    send(sock_a4, "WATCH", foo4)                  # +OK (missing)
    send(sock_b4, "RPUSH", foo4, "a")             # :1 (create, version 1)
    send(sock_a4, "MULTI")                        # +OK
    send(sock_a4, "SET", bar4 := f"{prefix}_bar4", "500")  # +QUEUED
    send(sock_a4, "EXEC")                         # ('NULL_ARRAY', None) — abort

    print("\n=== WATCH Non-Existent Test 5: Missing key → XADD creates → abort ===")
    foo5 = f"{prefix}_foo5"
    sock_a5 = socket.create_connection((host, port), timeout=5)
    sock_b5 = socket.create_connection((host, port), timeout=5)
    send(sock_a5, "WATCH", foo5)                  # +OK (missing)
    send(sock_b5, "XADD", foo5, "0-1", "a", "b")  # "0-1" (create, version 1)
    send(sock_a5, "MULTI")                        # +OK
    send(sock_a5, "SET", bar5 := f"{prefix}_bar5", "500")  # +QUEUED
    send(sock_a5, "EXEC")                         # ('NULL_ARRAY', None) — abort

    print("\n=== WATCH Non-Existent Test 6: Khud create kiya → abort ===")
    foo6 = f"{prefix}_foo6"
    sock_a6 = socket.create_connection((host, port), timeout=5)
    send(sock_a6, "WATCH", foo6)                  # +OK (missing)
    send(sock_a6, "SET", foo6, "999")             # +OK (khud create, version 1)
    send(sock_a6, "MULTI")                        # +OK
    send(sock_a6, "SET", bar6 := f"{prefix}_bar6", "500")  # +QUEUED
    send(sock_a6, "EXEC")                         # ('NULL_ARRAY', None) — abort

    for s in [sock_a, sock_b, sock_a2, sock_a3, sock_b3, sock_a4, sock_b4, sock_a5, sock_b5, sock_a6]:
        s.close()
def run_unwatch_tests(host, port):
    """UNWATCH — clear watched keys."""
    prefix = f"uw_{time.time_ns()}"
    foo = f"{prefix}_foo"
    bar = f"{prefix}_bar"
    baz = f"{prefix}_baz"

    # Setup
    send(sock_uw, "SET", foo, "100")
    send(sock_uw, "SET", bar, "200")

    print("\n=== UNWATCH Test 1: WATCH → UNWATCH → modify → EXEC normal ===")
    sock_a = socket.create_connection((host, port), timeout=5)
    sock_b = socket.create_connection((host, port), timeout=5)

    send(sock_a, "WATCH", foo, bar)               # +OK
    send(sock_a, "UNWATCH")                       # +OK
    send(sock_b, "SET", foo, "999")               # +OK — foo modify
    send(sock_a, "MULTI")                         # +OK
    send(sock_a, "SET", baz, "500")               # +QUEUED
    send(sock_a, "EXEC")                          # ('ARRAY', [('SIMPLE', 'OK')]) — no abort

    with socket.create_connection((host, port), timeout=5) as s:
        s.sendall(encode_resp("GET", baz))
        print(f"[verify] GET {baz} -> {decode_resp(s)}")   # ('BULK', '500')

    print("\n=== UNWATCH Test 2: UNWATCH without WATCH → +OK ===")
    send(sock_uw, "UNWATCH")                      # ('SIMPLE', 'OK')

    print("\n=== UNWATCH Test 3: UNWATCH with args → error ===")
    send(sock_uw, "UNWATCH", "foo")               # ('ERROR', "ERR wrong number of arguments for 'unwatch' command")

    print("\n=== UNWATCH Test 4: UNWATCH inside MULTI → +OK (not queued) ===")
    sock_a2 = socket.create_connection((host, port), timeout=5)
    send(sock_a2, "WATCH", foo)                   # +OK
    send(sock_a2, "MULTI")                        # +OK
    send(sock_a2, "UNWATCH")                      # ('SIMPLE', 'OK') — not QUEUED
    send(sock_a2, "SET", baz, "600")              # +QUEUED
    send(sock_a2, "EXEC")                         # ('ARRAY', [('SIMPLE', 'OK')])

    print("\n=== UNWATCH Test 5: WATCH → UNWATCH → WATCH → modify → abort ===")
    foo5 = f"{prefix}_foo5"
    send(sock_uw, "SET", foo5, "1")
    sock_a5 = socket.create_connection((host, port), timeout=5)
    sock_b5 = socket.create_connection((host, port), timeout=5)
    send(sock_a5, "WATCH", foo5)                  # +OK
    send(sock_a5, "UNWATCH")                      # +OK
    send(sock_a5, "WATCH", foo5)                  # +OK (naya snapshot)
    send(sock_b5, "SET", foo5, "999")             # +OK — modify
    send(sock_a5, "MULTI")                        # +OK
    send(sock_a5, "SET", f"{prefix}_x", "1")      # +QUEUED
    send(sock_a5, "EXEC")                         # ('NULL_ARRAY', None) — abort

    print("\n=== UNWATCH Test 6: Regression — normal WATCH/EXEC still work ===")
    foo6 = f"{prefix}_foo6"
    send(sock_uw, "SET", foo6, "1")
    sock_a6 = socket.create_connection((host, port), timeout=5)
    sock_b6 = socket.create_connection((host, port), timeout=5)
    send(sock_a6, "WATCH", foo6)                  # +OK
    send(sock_b6, "SET", foo6, "2")               # +OK — modify
    send(sock_a6, "MULTI")                        # +OK
    send(sock_a6, "SET", f"{prefix}_y", "1")      # +QUEUED
    send(sock_a6, "EXEC")                         # ('NULL_ARRAY', None) — abort (normal behavior)

    for s in [sock_a, sock_b, sock_a2, sock_a5, sock_b5, sock_a6, sock_b6]:
        s.close()
def run_exec_clears_watch_tests(host, port):
    """EXEC clears watched keys (success aur abort dono pe)."""
    prefix = f"ecw_{time.time_ns()}"
    foo = f"{prefix}_foo"
    bar = f"{prefix}_bar"

    # Setup
    send(sock_ecw, "SET", foo, "100")

    print("\n=== EXEC Clears Watch Test 1: Abort → watch clear → next EXEC succeeds ===")
    sock_a = socket.create_connection((host, port), timeout=5)
    sock_b = socket.create_connection((host, port), timeout=5)

    send(sock_a, "WATCH", foo)                    # +OK
    send(sock_b, "SET", foo, "100")               # +OK — modify (100→100 bhi bump karta hai)
    send(sock_a, "MULTI")                         # +OK
    send(sock_a, "SET", bar, "200")               # +QUEUED
    send(sock_a, "EXEC")                          # ('NULL_ARRAY', None) — abort

    # Naya transaction — koi WATCH nahi
    send(sock_a, "MULTI")                         # +OK
    send(sock_a, "SET", bar, "200")               # +QUEUED
    send(sock_a, "EXEC")                          # ('ARRAY', [('SIMPLE', 'OK')]) — succeeds

    with socket.create_connection((host, port), timeout=5) as s:
        s.sendall(encode_resp("GET", bar))
        print(f"[verify] GET {bar} -> {decode_resp(s)}")   # ('BULK', '200')

    print("\n=== EXEC Clears Watch Test 2: Success → watch clear → next EXEC succeeds ===")
    foo2 = f"{prefix}_foo2"
    bar2 = f"{prefix}_bar2"
    send(sock_ecw, "SET", foo2, "100")
    sock_a2 = socket.create_connection((host, port), timeout=5)
    sock_b2 = socket.create_connection((host, port), timeout=5)

    send(sock_a2, "WATCH", foo2)                  # +OK
    send(sock_a2, "MULTI")                        # +OK
    send(sock_a2, "SET", bar2, "200")             # +QUEUED
    send(sock_a2, "EXEC")                         # ('ARRAY', [('SIMPLE', 'OK')]) — success, watch clear

    # B modifies foo2 — A ka watch clear tha
    send(sock_b2, "SET", foo2, "999")             # +OK
    send(sock_a2, "MULTI")                        # +OK
    send(sock_a2, "SET", f"{prefix}_x", "1")      # +QUEUED
    send(sock_a2, "EXEC")                         # ('ARRAY', [('SIMPLE', 'OK')]) — succeeds

    print("\n=== EXEC Clears Watch Test 3: Abort → re-WATCH → modify → abort ===")
    foo3 = f"{prefix}_foo3"
    send(sock_ecw, "SET", foo3, "1")
    sock_a3 = socket.create_connection((host, port), timeout=5)
    sock_b3 = socket.create_connection((host, port), timeout=5)
    send(sock_a3, "WATCH", foo3)                  # +OK
    send(sock_b3, "SET", foo3, "2")               # +OK — modify
    send(sock_a3, "MULTI")                        # +OK
    send(sock_a3, "SET", f"{prefix}_y", "1")      # +QUEUED
    send(sock_a3, "EXEC")                         # ('NULL_ARRAY', None) — abort, watch clear
    # Re-watch
    send(sock_a3, "WATCH", foo3)                  # +OK (naya snapshot)
    send(sock_b3, "SET", foo3, "3")               # +OK — modify
    send(sock_a3, "MULTI")                        # +OK
    send(sock_a3, "SET", f"{prefix}_z", "1")      # +QUEUED
    send(sock_a3, "EXEC")                         # ('NULL_ARRAY', None) — abort (naya watch active)

    print("\n=== EXEC Clears Watch Test 4: Regression — WATCH still works ===")
    foo4 = f"{prefix}_foo4"
    send(sock_ecw, "SET", foo4, "1")
    sock_a4 = socket.create_connection((host, port), timeout=5)
    sock_b4 = socket.create_
def run_discard_watch_tests(host, port):
    """DISCARD clears watched keys."""
    prefix = f"dw_{time.time_ns()}"
    foo = f"{prefix}_foo"
    bar = f"{prefix}_bar"

    print("\n=== DISCARD+WATCH Test 1: WATCH → modify → MULTI → DISCARD → EXEC normal ===")
    sock_a = socket.create_connection((host, port), timeout=5)
    sock_b = socket.create_connection((host, port), timeout=5)

    send(sock_a, "WATCH", foo)                    # +OK (missing)
    send(sock_b, "SET", foo, "999")               # +OK (modify)
    send(sock_a, "MULTI")                         # +OK
    send(sock_a, "SET", bar, "200")               # +QUEUED
    send(sock_a, "DISCARD")                       # +OK (watch clear)
    send(sock_a, "MULTI")                         # +OK
    send(sock_a, "SET", bar, "200")               # +QUEUED
    send(sock_a, "EXEC")                          # ('ARRAY', [('SIMPLE', 'OK')]) — no abort

    with socket.create_connection((host, port), timeout=5) as s:
        s.sendall(encode_resp("GET", bar))
        print(f"[verify] GET {bar} -> {decode_resp(s)}")   # ('BULK', '200')

    print("\n=== DISCARD+WATCH Test 2: EXEC abort clears watch ===")
    foo2 = f"{prefix}_foo2"
    bar2 = f"{prefix}_bar2"
    sock_a2 = socket.create_connection((host, port), timeout=5)
    sock_b2 = socket.create_connection((host, port), timeout=5)
    send(sock_a2, "WATCH", foo2)                  # +OK (missing)
    send(sock_b2, "SET", foo2, "100")             # +OK (modify)
    send(sock_a2, "MULTI")                        # +OK
    send(sock_a2, "SET", bar2, "200")             # +QUEUED
    send(sock_a2, "EXEC")                         # ('NULL_ARRAY', None) — abort
    send(sock_a2, "MULTI")                        # +OK
    send(sock_a2, "SET", bar2, "200")             # +QUEUED
    send(sock_a2, "EXEC")                         # ('ARRAY', [('SIMPLE', 'OK')]) — no abort

    print("\n=== DISCARD+WATCH Test 3: DISCARD without MULTI pe watch clear nahi ===")
    foo3 = f"{prefix}_foo3"
    sock_a3 = socket.create_connection((host, port), timeout=5)
    sock_b3 = socket.create_connection((host, port), timeout=5)
    send(sock_a3, "WATCH", foo3)                  # +OK (missing)
    send(sock_a3, "DISCARD")                      # ('ERROR', 'ERR DISCARD without MULTI')
    send(sock_b3, "SET", foo3, "999")             # +OK (modify)
    send(sock_a3, "MULTI")                        # +OK
    send(sock_a3, "SET", f"{prefix}_x", "1")      # +QUEUED
    send(sock_a3, "EXEC")                         # ('NULL_ARRAY', None) — abort (watch still active)

    print("\n=== DISCARD+WATCH Test 4: DISCARD keeps isMulti false, queue clear ===")
    sock_a4 = socket.create_connection((host, port), timeout=5)
    send(sock_a4, "MULTI")                        # +OK
    send(sock_a4, "SET", f"{prefix}_y", "1")      # +QUEUED
    send(sock_a4, "SET", f"{prefix}_z", "2")      # +QUEUED
    send(sock_a4, "DISCARD")                      # +OK
    send(sock_a4, "EXEC")                         # ('ERROR', 'ERR EXEC without MULTI')

    for s in [sock_a, sock_b, sock_a2, sock_b2, sock_a3, sock_b3, sock_a4]:
        s.close()
if __name__ == "__main__":
    main()