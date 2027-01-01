"""Redis server tests - sab kuch synchronous, ek ke baad ek (no threads).

Usage: python redis_tests.py [port]

Step format:  <connection> <command...>   # expected
  A> CMD     sirf bhejo (reply baad me)
  A<         pending reply padho
  sleep 0.2  ruko
  {p}        har run me unique prefix
"""
import select
import shlex
import socket
import sys
import time


def encode_resp(*args):
    out = f"*{len(args)}\r\n".encode()
    for a in args:
        b = str(a).encode("utf-8")
        out += f"${len(b)}\r\n".encode() + b + b"\r\n"
    return out


def recv_exact(sock, length):
    data = bytearray()
    while len(data) < length:
        chunk = sock.recv(length - len(data))
        if not chunk:
            raise ConnectionError("Socket closed while reading RESP response")
        data.extend(chunk)
    return bytes(data)


def read_resp_line(sock):
    line = bytearray()
    while not line.endswith(b"\r\n"):
        line.extend(recv_exact(sock, 1))
    return bytes(line[:-2])


def decode_resp(sock):
    prefix = recv_exact(sock, 1).decode("ascii")
    line = read_resp_line(sock)
    if prefix == "+":
        return ("SIMPLE", line.decode())
    if prefix == "-":
        return ("ERROR", line.decode())
    if prefix == ":":
        return ("INTEGER", int(line))
    if prefix == "$":
        n = int(line)
        if n == -1:
            return ("NULL", None)
        return ("BULK", recv_exact(sock, n + 2)[:-2].decode())
    if prefix == "*":
        n = int(line)
        if n == -1:
            return ("NULL_ARRAY", None)
        return ("ARRAY", [decode_resp(sock) for _ in range(n)])
    raise ValueError(f"Unknown RESP prefix: {prefix!r}")


def run_steps(host, port, script):
    script = script.replace("{p}", f"t{time.time_ns()}")
    conns = {}
    try:
        for line in script.strip().splitlines():
            line = line.strip()
            if not line:
                continue
            if line.startswith("#"):
                print(f"\n=== {line.lstrip('# ')} ===")
                continue
            parts = shlex.split(line, comments=True)
            name, args = parts[0], parts[1:]
            if name == "sleep":
                time.sleep(float(args[0]))
                continue
            key = name.rstrip("<>")
            if key not in conns:
                conns[key] = socket.create_connection((host, port), timeout=5)
            sock = conns[key]
            if not name.endswith("<"):
                print(f">>> [{key}] {args}")
                sock.sendall(encode_resp(*args))
            if name.endswith(">"):
                # thoda ruko aur check karo ki command sach me block hua
                if select.select([sock], [], [], 0.3)[0]:
                    print("    WARNING: reply turant aa gaya, block nahi hua")
                continue
            start = time.monotonic()
            resp = decode_resp(sock)
            note = f"   ({line.split('#', 1)[1].strip()})" if "#" in line else ""
            print(f"<<< [{key}] {resp}  {time.monotonic() - start:.3f}s{note}")
    finally:
        for s in conns.values():
            s.close()


BASIC = """
# PING / ECHO
c PING
c ECHO hello
c ECHO "hello world"
c ECHO hello world            # error
# SET / GET / expiry
c SET name Alice
c GET name
c GET missing
c SET foo bar PX 100
c GET foo
sleep 0.2
c GET foo                     # nil
c SET tmp value EX 1
c GET tmp
sleep 1.5
c GET tmp                     # nil
# RPUSH
c RPUSH list_key foo
c RPUSH list_key bar
c RPUSH list_key baz
c RPUSH list2 a b c
c RPUSH list2 d e
# Errors
c RPUSH list_key
c RPUSH
c GET
c SET k v PX abc
c SET k v PX -5
c SET k v XX 100
c FOOBAR
# LRANGE
c RPUSH my_list a b c d e
c LRANGE my_list 0 1
c LRANGE my_list 2 4
c LRANGE my_list 0 4
c LRANGE my_list 2 2
c LRANGE my_list 0 0
c LRANGE missing 0 5
c LRANGE my_list 5 10
c LRANGE my_list 10 15
c LRANGE my_list 2 100
c LRANGE my_list 3 2
c LRANGE my_list              # error
c LRANGE my_list 0            # error
c LRANGE my_list abc 2        # error
c LRANGE my_list -1 2         # negative index valid hai, empty
c RPUSH neg_list a b c d e
c LRANGE neg_list -2 -1
c LRANGE neg_list 0 -3
c LRANGE neg_list 2 -1
c LRANGE neg_list -5 -1
c LRANGE neg_list -5 -5
c LRANGE neg_list -1 -1
c LRANGE neg_list -6 -1
c LRANGE neg_list 0 -6        # empty
c LRANGE neg_list -6 -6       # Redis: [a]
c LRANGE neg_list -100 100
c LRANGE neg_list -3 -2
# LPUSH
c LPUSH lpush_list c
c LPUSH lpush_list b a
c LRANGE lpush_list 0 -1      # a b c
c LPUSH lpush2 x y z
c LRANGE lpush2 0 -1          # z y x
c LPUSH mixed b
c LPUSH mixed a
c RPUSH mixed c
c RPUSH mixed d
c LRANGE mixed 0 -1           # a b c d
c LPUSH key
c LPUSH
# LLEN
c RPUSH llen_list a b c d
c LLEN llen_list
c LPUSH llen_list x
c LLEN llen_list
c LLEN missing_list
c LLEN
c LLEN key1 key2
# LPOP
c RPUSH lpop_list one two three four five
c LPOP lpop_list
c LRANGE lpop_list 0 -1
c LPOP lpop_list
c LPOP lpop_list
c LLEN lpop_list
c LPOP lpop_list
c LPOP lpop_list
c LPOP lpop_list              # nil
c LLEN lpop_list
c LPOP never_existed
c LPOP
c LPOP key1 key2              # error (key2 count nahi hai)
# LPOP with count
c RPUSH pop_list one two three four five
c LPOP pop_list 2
c LRANGE pop_list 0 -1
c LPOP pop_list 1
c LRANGE pop_list 0 -1
c LPOP pop_list 100
c LRANGE pop_list 0 -1
c LPOP missing_with_count 5   # Redis: null array
c RPUSH zero_list a b
c LPOP zero_list 0
c LRANGE zero_list 0 -1
c LPOP list -1
c LPOP list abc
c LPOP
c LPOP k 2 extra
# TYPE
c SET type_test hello
c TYPE type_test
c TYPE missing
c RPUSH type_list a b
c TYPE type_list
c SET type_exp x PX 100
c TYPE type_exp
sleep 0.2
c TYPE type_exp               # none
c TYPE
c TYPE k1 k2
"""

STREAMS = """
# XADD / TYPE
c XADD stream_key 0-1 foo bar
c TYPE stream_key
c XADD stream_key 0-2 temp 36 humidity 95
c XADD stream_key 0-3 x y
c TYPE stream_key
c XADD other_stream 1526919030474-0 temperature 36
c TYPE other_stream
c XADD stream 0-4 field
c XADD stream 0-4
c XADD stream
c XADD
# XADD auto sequence
c XADD s1 0-* foo bar         # 0-1
c XADD s2 5-* foo bar         # 5-0
c XADD s2 5-* bar baz         # 5-1
c XADD s2 5-* x y             # 5-2
c XADD s2 10-* a b            # 10-0
c XADD s2 3-* c d             # error
c XADD s2 10-* e f            # 10-1
c XADD s2 15-5 g h
c XADD s2 15-* i j            # 15-6
c XADD s1 0-* a b             # 0-2
c XADD s3 1-* field           # error
c XADD s3 abc-* a b           # error
# XADD auto ID
c XADD stream1 * foo bar
sleep 0.002
c XADD stream1 * bar baz
c XADD stream2 * a b
c XADD stream2 9999999999999-0 c d
c XADD stream2 * e f          # 9999999999999-1
c XADD stream3 5-* x y
c XADD stream3 * a b
c XADD stream3 5-5 c d        # error: ID chota hai
c XADD stream3 * e f
# XRANGE
c XADD xr_stream 0-1 foo bar
c XADD xr_stream 0-2 bar baz
c XADD xr_stream 0-3 baz foo
c XRANGE xr_stream 0-1 0-3
c XRANGE xr_stream 0-2 0-3
c XRANGE xr_stream 0-2 0-2
c XRANGE xr_stream 5-0 10-0
c XRANGE xr_stream 0 0
c XRANGE xr_stream 0-2 0
c XRANGE nonexistent 0-0 0-0
c XRANGE xr_stream
c XRANGE xr_stream 0-1
c XRANGE xr_stream abc 0-1
c XRANGE xr_stream 0-1 abc
# XRANGE - and +
c XADD xr 0-1 foo bar
c XADD xr 0-2 bar baz
c XADD xr 0-3 baz foo
c XRANGE xr - 0-2
c XRANGE xr - 0-3
c XRANGE xr - 0-1
c XRANGE xr - 0
c XRANGE missing - 0-5
c XRANGE xr 0-2 +
c XRANGE xr 0-1 +
c XRANGE xr - +
c XRANGE xr 5-0 +
c XRANGE missing 0-0 +
c XRANGE missing - +
c XRANGE xr 0 +
# XREAD
c XREAD STREAMS xr 0-0
c XREAD STREAMS xr 0-1
c XREAD STREAMS xr 0-2
c XREAD STREAMS xr 0-3        # nil
c XREAD STREAMS xr 999-0      # nil
c XREAD STREAMS missing 0-0   # nil
c XREAD streams xr 0-0
c XREAD
c XREAD STREAMS
c XREAD STREAMS xr
c XREAD WRONG xr 0-0
c XREAD STREAMS xr abc
"""

INCR = """
# INCR basics
c SET {p}_foo 41
c INCR {p}_foo                # 42
c INCR {p}_foo                # 43
c GET {p}_foo
c SET {p}_zero 0
c INCR {p}_zero
c SET {p}_neg -5
c INCR {p}_neg
c SET {p}_big 2147483647
c INCR {p}_big
c SET {p}_exp 10 PX 60000
c INCR {p}_exp
c TTL {p}_exp                 # -1 nahi aana chahiye
c INCR
c INCR k1 k2
"""

XREAD_BLOCK = """
# BLOCK 1: data pehle se hai
c XADD {p}_e 0-1 temp 95
a XREAD BLOCK 1000 STREAMS {p}_e 0-0
# BLOCK 2: block ke dauran XADD
b> XREAD BLOCK 3000 STREAMS {p}_n 0-0
c XADD {p}_n 0-1 temp 96
b<
# BLOCK 3: timeout
a XREAD BLOCK 500 STREAMS {p}_to 0-0      # nil
# BLOCK 4: multi stream
d> XREAD BLOCK 3000 STREAMS {p}_a {p}_b 0-0 0-0
c XADD {p}_b 0-1 x y
d<
# BLOCK 5: $ ke saath
c XADD {p}_d 0-1 temperature 96
e> XREAD BLOCK 0 STREAMS {p}_d $
c XADD {p}_d 0-2 temperature 95
e<                                        # sirf 0-2
# BLOCK 6: $ timeout
a XREAD BLOCK 500 STREAMS {p}_d $         # nil
# BLOCK 7: $ snapshot
g> XREAD BLOCK 0 STREAMS {p}_d $
c XADD {p}_d 0-3 x y
g<                                        # sirf 0-3
# BLOCK 8: non-blocking $
a XREAD STREAMS {p}_d $                   # nil
# BLOCK 9: multi stream $
c XADD {p}_t2a 0-1 a 1
c XADD {p}_t2b 0-5 b 2
h> XREAD BLOCK 0 STREAMS {p}_t2a {p}_t2b $ $
c XADD {p}_t2b 0-6 b 3
h<                                        # sirf t2b 0-6
"""

MULTI = """
# MULTI stage 1
a MULTI
a MULTI foo                   # error
a MULTI                       # nested error
b PING
a DISCARD
a PING
a ECHO hi
a SET k_multi v
a GET k_multi
# EXEC stage 1
x EXEC                        # EXEC without MULTI
y MULTI
z EXEC foo                    # error
# EXEC stage 2: empty transaction
e MULTI
e EXEC
e EXEC                        # error
e MULTI
e EXEC
e EXEC                        # error
# Queueing
m MULTI
m SET {p}_q 41                # QUEUED
m INCR {p}_q
m GET {p}_q
o GET {p}_q                   # nil, abhi execute nahi hua
m EXEC                        # OK, 42, 42
o GET {p}_q                   # 42
m MULTI
m MULTI                       # nested error
m EXEC
m MULTI
m FOOBAR                      # Redis: turant error
m EXEC                        # Redis: EXECABORT
m PING
m SET {p}_k v
m GET {p}_k
# EXEC with results
m MULTI
m GET {p}_order
m SET {p}_order hello
m GET {p}_order
m EXEC                        # nil, OK, hello
m SET {p}_non xyz
m MULTI
m INCR {p}_non
m EXEC                        # array me error
m EXEC                        # EXEC without MULTI
m PING
# DISCARD
d MULTI
d SET {p}_dis 41
d DISCARD
d EXEC                        # error
o GET {p}_dis                 # nil
d DISCARD                     # error
o DISCARD foo                 # error
d MULTI
d SET {p}_bar 99
d DISCARD
d MULTI
d SET {p}_bar 100
d EXEC
o GET {p}_bar                 # 100
d MULTI
d EXEC
# Transaction failures
t MULTI
t SET {p}_f xyz
t INCR {p}_f
t SET {p}_g 7
t EXEC                        # OK, error, OK
o GET {p}_f
o GET {p}_g
t SET {p}_k1 abc
t SET {p}_k2 def
t MULTI
t INCR {p}_k1
t INCR {p}_k2
t EXEC                        # do errors
t SET {p}_k3 notnum
t MULTI
t INCR {p}_k3
t SET {p}_k4 ok
t EXEC                        # error, OK
o GET {p}_k4
t MULTI
t FOOBAR
t SET {p}_after ok
t EXEC                        # Redis: EXECABORT
t EXEC
t PING
"""

WATCH = """
# WATCH stage 1
w WATCH mykey
w WATCH k1 k2 k3
w WATCH                       # error
w MULTI
w WATCH key                   # error
w EXEC
w MULTI
w SET {p}_reg 41
w INCR {p}_reg
w EXEC
# WATCH + EXEC
s SET {p}_foo 100
a WATCH {p}_foo
a MULTI
a SET {p}_bar 300
b SET {p}_foo 999
a EXEC                        # null array
s GET {p}_bar                 # nil
s GET {p}_foo                 # 999
s SET {p}_foo2 100
a2 WATCH {p}_foo2
a2 MULTI
a2 SET {p}_bar2 300
a2 EXEC
s GET {p}_bar2
s SET {p}_foo3 1
a3 WATCH {p}_foo3
a3 MULTI
a3 INCR {p}_foo3
a3 EXEC
a3 MULTI
a3 SET {p}_x 1
s SET {p}_foo3 999
a3 EXEC                       # OK, watch clear tha
s SET {p}_foo5 1
a5 WATCH {p}_foo5
a5 MULTI
a5 DISCARD
s SET {p}_foo5 999
a5 MULTI
a5 SET {p}_y 1
a5 EXEC                       # OK
"""

WATCH_KEYS = """
# Multiple keys
s SET {p}_foo 100
s SET {p}_bar 200
s SET {p}_baz 300
a WATCH {p}_foo {p}_bar {p}_baz
b SET {p}_bar 999
a MULTI
a SET {p}_foo 400
a EXEC                        # null array
s GET {p}_foo                 # 100
a WATCH {p}_foo {p}_bar
b SET {p}_foo 555
a MULTI
a SET {p}_bar 888
a EXEC                        # null array
a WATCH {p}_foo {p}_bar {p}_baz
b SET {p}_baz 777
a MULTI
a SET {p}_foo 1
a EXEC                        # null array
a WATCH {p}_foo {p}_bar {p}_baz
a MULTI
a SET {p}_qux 1
a EXEC                        # OK
a WATCH {p}_foo
a WATCH {p}_bar
b SET {p}_bar 12345
a MULTI
a SET {p}_baz 2
a EXEC                        # null array
# Non-existent keys
a WATCH {p}_n1
b SET {p}_n1 300
a MULTI
a SET {p}_r1 500
a EXEC                        # null array
s GET {p}_r1                  # nil
a WATCH {p}_n2
a MULTI
a SET {p}_r2 500
a EXEC                        # OK
s GET {p}_r2
a WATCH {p}_n3
b INCR {p}_n3
a MULTI
a SET {p}_r3 500
a EXEC                        # null array
a WATCH {p}_n4
b RPUSH {p}_n4 a
a MULTI
a SET {p}_r4 500
a EXEC                        # null array
a WATCH {p}_n5
b XADD {p}_n5 0-1 a b
a MULTI
a SET {p}_r5 500
a EXEC                        # null array
a WATCH {p}_n6
a SET {p}_n6 999
a MULTI
a SET {p}_r6 500
a EXEC                        # null array
"""

UNWATCH = """
# UNWATCH
s SET {p}_foo 100
s SET {p}_bar 200
a WATCH {p}_foo {p}_bar
a UNWATCH
b SET {p}_foo 999
a MULTI
a SET {p}_baz 500
a EXEC                        # OK
s GET {p}_baz
s UNWATCH
s UNWATCH foo                 # error
a WATCH {p}_foo
a MULTI
a UNWATCH                     # Redis: QUEUED
a SET {p}_baz 600
a EXEC                        # Redis: OK, OK
s SET {p}_foo5 1
a WATCH {p}_foo5
a UNWATCH
a WATCH {p}_foo5
b SET {p}_foo5 999
a MULTI
a SET {p}_x 1
a EXEC                        # null array
# EXEC clears watch
s SET {p}_e 100
a WATCH {p}_e
b SET {p}_e 100
a MULTI
a SET {p}_eb 200
a EXEC                        # null array
a MULTI
a SET {p}_eb 200
a EXEC                        # OK
s GET {p}_eb
a WATCH {p}_e
a MULTI
a SET {p}_eb 200
a EXEC                        # OK
b SET {p}_e 999
a MULTI
a SET {p}_x 1
a EXEC                        # OK
a WATCH {p}_e
b SET {p}_e 2
a MULTI
a SET {p}_y 1
a EXEC                        # null array
a WATCH {p}_e
b SET {p}_e 3
a MULTI
a SET {p}_z 1
a EXEC                        # null array
s SET {p}_e4 1
a WATCH {p}_e4                # Test 4: original code yahan kata hua tha
b SET {p}_e4 2
a MULTI
a SET {p}_z4 1
a EXEC                        # null array
# DISCARD clears watch
a WATCH {p}_w1
b SET {p}_w1 999
a MULTI
a SET {p}_wb 200
a DISCARD
a MULTI
a SET {p}_wb 200
a EXEC                        # OK
s GET {p}_wb
a WATCH {p}_w2
b SET {p}_w2 100
a MULTI
a SET {p}_wc 200
a EXEC                        # null array
a MULTI
a SET {p}_wc 200
a EXEC                        # OK
a WATCH {p}_w3
a DISCARD                     # error, watch active rahega
b SET {p}_w3 999
a MULTI
a SET {p}_x 1
a EXEC                        # null array
a MULTI
a SET {p}_y 1
a SET {p}_z 2
a DISCARD
a EXEC                        # error
"""

CONFIG = """
# RDB CONFIG GET
c CONFIG GET dir
c CONFIG GET dbfilename
c CONFIG GET nonexistent      # empty array
c CONFIG                      # error
c CONFIG GET                  # error
c CONFIG SET dir /tmp         # real Redis 7 me protected error
"""


def run_concurrent_incr(host, port):
    """Do connections par bina threads ke: pehle dono bhejo, phir dono padho."""
    print("\n=== INCR: 2 connections x 100 ===")
    key = f"ctr_{time.time_ns()}"
    with socket.create_connection((host, port), timeout=5) as a, \
         socket.create_connection((host, port), timeout=5) as b:
        for _ in range(100):
            a.sendall(encode_resp("INCR", key))
            b.sendall(encode_resp("INCR", key))
            decode_resp(a)
            decode_resp(b)
        a.sendall(encode_resp("GET", key))
        print(f"Final: {decode_resp(a)}   (expect 200)")
def send(sock, *args):
    """Command bhejo, request aur response print karo."""
    print(f">>> {list(args)}")
    sock.sendall(encode_resp(*args))
    resp = decode_resp(sock)
    print(f"<<< {resp}\n")
    return resp

def run_rdb_stage1_tests(host, port):
    """RDB stage 1 — CONFIG GET dir/dbfilename (flags se set)."""
    prefix = f"rdb1_{time.time_ns()}"

    with socket.create_connection((host, port), timeout=5) as sock:
        print("\n=== RDB Stage1 Test 1: CONFIG GET dir ===")
        send(sock, "CONFIG", "GET", "dir")           # ('ARRAY', [('BULK', 'dir'), ('BULK', '/tmp/redis-data')])

        print("\n=== RDB Stage1 Test 2: CONFIG GET dbfilename ===")
        send(sock, "CONFIG", "GET", "dbfilename")    # ('ARRAY', [('BULK', 'dbfilename'), ('BULK', 'rdbfile')])

        print("\n=== RDB Stage1 Test 3: CONFIG GET unknown param → empty array ===")
        send(sock, "CONFIG", "GET", "nonexistent_param")   # ('ARRAY', [])

        print("\n=== RDB Stage1 Test 4: CONFIG with wrong args count ===")
        send(sock, "CONFIG")                         # ('ERROR', "ERR wrong number of arguments for 'config|get' command")
        send(sock, "CONFIG", "GET")                  # ('ERROR', "ERR wrong number of arguments for 'config|get' command")
        send(sock, "CONFIG", "GET", "dir", "extra")  # ('ERROR', "ERR wrong number of arguments for 'config|get' command")

        print("\n=== RDB Stage1 Test 5: CONFIG with unknown subcommand ===")
        send(sock, "CONFIG", "SET", "dir", "/tmp")   # ('ERROR', "ERR unknown subcommand 'SET'. Try CONFIG HELP.")

        print("\n=== RDB Stage1 Test 6: Case-insensitive command/param ===")
        send(sock, "config", "get", "dir")           # ('ARRAY', [('BULK', 'dir'), ('BULK', '/tmp/redis-data')])
        send(sock, "CONFIG", "GET", "DIR")           # ('ARRAY', [('BULK', 'dir'), ('BULK', '/tmp/redis-data')])

        print("\n=== RDB Stage1 Test 7: CONFIG GET inside MULTI → QUEUED ===")
        send(sock, "MULTI")                          # ('SIMPLE', 'OK')
        send(sock, "CONFIG", "GET", "dir")           # ('SIMPLE', 'QUEUED')
        send(sock, "EXEC")                           # ('ARRAY', [('ARRAY', [('BULK', 'dir'), ('BULK', '/tmp/redis-data')])])

        print("\n=== RDB Stage1 Test 8: Regression — PING/SET/GET ===")
        key = f"{prefix}_k"
        send(sock, "PING")                           # ('SIMPLE', 'PONG')
        send(sock, "SET", key, "value")              # ('SIMPLE', 'OK')
        send(sock, "GET", key)                       # ('BULK', 'value')
def run_rdb_stage2_tests(host, port):
    """RDB stage 2 — single key read + KEYS '*'."""
    prefix = f"rdb2_{time.time_ns()}"

    with socket.create_connection((host, port), timeout=5) as sock:
        print("\n=== RDB Stage2 Test 1: KEYS '*' returns loaded key ===")
        send(sock, "KEYS", "*")              # ('ARRAY', [('BULK', 'foo')])

        print("\n=== RDB Stage2 Test 2: GET loaded key ===")
        send(sock, "GET", "foo")             # ('BULK', 'bar')

        print("\n=== RDB Stage2 Test 3: KEYS '*' no match ===")
        send(sock, "KEYS", "nonexistent*")   # ('ARRAY', [])

        print("\n=== RDB Stage2 Test 4: KEYS wrong args ===")
        send(sock, "KEYS")                   # ('ERROR', "ERR wrong number of arguments for 'keys' command")
        send(sock, "KEYS", "*", "extra")     # ('ERROR', "ERR wrong number of arguments for 'keys' command")

        print("\n=== RDB Stage2 Test 5: Regression — SET/GET still work ===")
        key = f"{prefix}_k"
        send(sock, "SET", key, "value")      # ('SIMPLE', 'OK')
        send(sock, "GET", key)               # ('BULK', 'value')
        send(sock, "KEYS", "*")              # ('ARRAY', [('BULK', 'foo'), ('BULK', key)])  # order may vary
def run_rdb_stage3_tests(host, port):
    """RDB stage 3 — value read (length-prefixed strings) + GET."""
    prefix = f"rdb3_{time.time_ns()}"

    with socket.create_connection((host, port), timeout=5) as sock:
        print("\n=== RDB Stage3 Test 1: GET loaded key returns value ===")
        send(sock, "GET", "foo")             # ('BULK', 'bar')

        print("\n=== RDB Stage3 Test 2: GET missing key → null bulk ===")
        send(sock, "GET", "nonexistent_key") # ('NULL', None)

        print("\n=== RDB Stage3 Test 3: KEYS '*' still works ===")
        send(sock, "KEYS", "*")              # ('ARRAY', [('BULK', 'foo')])

        print("\n=== RDB Stage3 Test 4: GET after SET (override) ===")
        key = f"{prefix}_k"
        send(sock, "SET", key, "newvalue")   # ('SIMPLE', 'OK')
        send(sock, "GET", key)               # ('BULK', 'newvalue')

        print("\n=== RDB Stage3 Test 5: Regression — PING/INCR ===")
        send(sock, "PING")                   # ('SIMPLE', 'PONG')
        send(sock, "INCR", f"{prefix}_cnt")  # ('INTEGER', 1)
        send(sock, "GET", f"{prefix}_cnt")   # ('BULK', '1')
def run_rdb_stage4_tests(host, port):
    """RDB stage 4 — multiple keys read + KEYS '*'."""
    prefix = f"rdb4_{time.time_ns()}"

    with socket.create_connection((host, port), timeout=5) as sock:
        print("\n=== RDB Stage4 Test 1: KEYS '*' returns multiple keys ===")
        send(sock, "KEYS", "*")              # ('ARRAY', [('BULK', 'foo'), ('BULK', 'baz')])  # order may vary

        print("\n=== RDB Stage4 Test 2: GET each loaded key ===")
        send(sock, "GET", "foo")             # ('BULK', 'bar')
        send(sock, "GET", "baz")             # ('BULK', 'qux')

        print("\n=== RDB Stage4 Test 3: GET missing key → null bulk ===")
        send(sock, "GET", "nonexistent")     # ('NULL', None)

        print("\n=== RDB Stage4 Test 4: KEYS '*' after adding new key ===")
        key = f"{prefix}_new"
        send(sock, "SET", key, "val")        # ('SIMPLE', 'OK')
        send(sock, "KEYS", "*")              # ('ARRAY', [('BULK', 'foo'), ('BULK', 'baz'), ('BULK', key)])

        print("\n=== RDB Stage4 Test 5: KEYS pattern match ===")
        send(sock, "KEYS", "foo*")           # ('ARRAY', [('BULK', 'foo')])
        send(sock, "KEYS", "nonexistent*")   # ('ARRAY', [])

        print("\n=== RDB Stage4 Test 6: KEYS wrong args ===")
        send(sock, "KEYS")                   # ('ERROR', "ERR wrong number of arguments for 'keys' command")
        send(sock, "KEYS", "*", "extra")     # ('ERROR', "ERR wrong number of arguments for 'keys' command")

        print("\n=== RDB Stage4 Test 7: Regression — PING/SET/GET ===")
        send(sock, "PING")                   # ('SIMPLE', 'PONG')
        send(sock, "SET", f"{prefix}_k", "v")  # ('SIMPLE', 'OK')
        send(sock, "GET", f"{prefix}_k")     # ('BULK', 'v')
def run_rdb_stage5_tests(host, port):
    """RDB stage 5 — multiple string values read + GET."""
    prefix = f"rdb5_{time.time_ns()}"

    with socket.create_connection((host, port), timeout=5) as sock:
        print("\n=== RDB Stage5 Test 1: GET each loaded key returns value ===")
        send(sock, "GET", "foo")             # ('BULK', 'bar')
        send(sock, "GET", "baz")             # ('BULK', 'qux')

        print("\n=== RDB Stage5 Test 2: GET missing key → null bulk ===")
        send(sock, "GET", "nonexistent")     # ('NULL', None)

        print("\n=== RDB Stage5 Test 3: KEYS '*' still works ===")
        send(sock, "KEYS", "*")              # ('ARRAY', [('BULK', 'foo'), ('BULK', 'baz')])  # order may vary

        print("\n=== RDB Stage5 Test 4: GET after SET (override) ===")
        key = f"{prefix}_k"
        send(sock, "SET", key, "newval")     # ('SIMPLE', 'OK')
        send(sock, "GET", key)               # ('BULK', 'newval')

        print("\n=== RDB Stage5 Test 5: Regression — PING/INCR/GET ===")
        send(sock, "PING")                   # ('SIMPLE', 'PONG')
        send(sock, "INCR", f"{prefix}_cnt")  # ('INTEGER', 1)
        send(sock, "GET", f"{prefix}_cnt")   # ('BULK', '1')
def run_rdb_stage6_tests(host, port):
    """RDB stage 6 — expiry read (expired → null bulk, valid → value)."""
    prefix = f"rdb6_{time.time_ns()}"

    with socket.create_connection((host, port), timeout=5) as sock:
        print("\n=== RDB Stage6 Test 1: Valid key (no expiry) ===")
        send(sock, "GET", "foo")             # ('BULK', 'bar')

        print("\n=== RDB Stage6 Test 2: Expired key → null bulk ===")
        send(sock, "GET", "baz")             # ('NULL', None)

        print("\n=== RDB Stage6 Test 3: Future expiry key → value ===")
        send(sock, "GET", "quux")            # ('BULK', 'corge')

        print("\n=== RDB Stage6 Test 4: Missing key → null bulk ===")
        send(sock, "GET", "nonexistent")     # ('NULL', None)

        print("\n=== RDB Stage6 Test 5: KEYS '*' includes expired keys ===")
        # Note: Redis KEYS mein expired keys bhi dikh sakti hain (passive expiry)
        send(sock, "KEYS", "*")              # ('ARRAY', [...])  # order may vary

        print("\n=== RDB Stage6 Test 6: Regression — SET/GET/INCR ===")
        key = f"{prefix}_k"
        send(sock, "SET", key, "val")        # ('SIMPLE', 'OK')
        send(sock, "GET", key)               # ('BULK', 'val')
        send(sock, "INCR", f"{prefix}_cnt")  # ('INTEGER', 1)
        send(sock, "GET", f"{prefix}_cnt")   # ('BULK', '1')
def run_aof_stage1_tests(host, port):
    """AOF stage 1 — default config values via CONFIG GET."""
    prefix = f"aof1_{time.time_ns()}"

    with socket.create_connection((host, port), timeout=5) as sock:
        print("\n=== AOF Stage1 Test 1: CONFIG GET appendonly ===")
        send(sock, "CONFIG", "GET", "appendonly")      # ('ARRAY', [('BULK', 'appendonly'), ('BULK', 'no')])

        print("\n=== AOF Stage1 Test 2: CONFIG GET appenddirname ===")
        send(sock, "CONFIG", "GET", "appenddirname")   # ('ARRAY', [('BULK', 'appenddirname'), ('BULK', 'appendonlydir')])

        print("\n=== AOF Stage1 Test 3: CONFIG GET appendfilename ===")
        send(sock, "CONFIG", "GET", "appendfilename")  # ('ARRAY', [('BULK', 'appendfilename'), ('BULK', 'appendonly.aof')])

        print("\n=== AOF Stage1 Test 4: CONFIG GET appendfsync ===")
        send(sock, "CONFIG", "GET", "appendfsync")     # ('ARRAY', [('BULK', 'appendfsync'), ('BULK', 'everysec')])

        print("\n=== AOF Stage1 Test 5: CONFIG GET dir (non-empty) ===")
        resp = send(sock, "CONFIG", "GET", "dir")      # ('ARRAY', [('BULK', 'dir'), ('BULK', '<cwd>')])
        # Note: value depends on server's --dir flag or user.dir

        print("\n=== AOF Stage1 Test 6: Unknown param → empty array ===")
        send(sock, "CONFIG", "GET", "nonexistent_aof_param")  # ('ARRAY', [])

        print("\n=== AOF Stage1 Test 7: Case-insensitive param ===")
        send(sock, "CONFIG", "GET", "APPENDONLY")      # ('ARRAY', [('BULK', 'appendonly'), ('BULK', 'no')])

        print("\n=== AOF Stage1 Test 8: Regression — RDB config still works ===")
        send(sock, "CONFIG", "GET", "dbfilename")      # ('ARRAY', [('BULK', 'dbfilename'), ('BULK', 'dump.rdb')])

        print("\n=== AOF Stage1 Test 9: Regression — PING/SET/GET ===")
        key = f"{prefix}_k"
        send(sock, "PING")                             # ('SIMPLE', 'PONG')
        send(sock, "SET", key, "v")                    # ('SIMPLE', 'OK')
        send(sock, "GET", key)                         # ('BULK', 'v')
def run_aof_stage2_tests(host, port):
    """AOF stage 2 — command-line flags override CONFIG GET values."""
    prefix = f"aof2_{time.time_ns()}"

    with socket.create_connection((host, port), timeout=5) as sock:
        print("\n=== AOF Stage2 Test 1: CONFIG GET appendonly (flag value) ===")
        send(sock, "CONFIG", "GET", "appendonly")      # ('ARRAY', [('BULK', 'appendonly'), ('BULK', 'yes')])

        print("\n=== AOF Stage2 Test 2: CONFIG GET appenddirname (flag value) ===")
        send(sock, "CONFIG", "GET", "appenddirname")   # ('ARRAY', [('BULK', 'appenddirname'), ('BULK', 'mydir')])

        print("\n=== AOF Stage2 Test 3: CONFIG GET appendfilename (flag value) ===")
        send(sock, "CONFIG", "GET", "appendfilename")  # ('ARRAY', [('BULK', 'appendfilename'), ('BULK', 'my.aof')])

        print("\n=== AOF Stage2 Test 4: CONFIG GET appendfsync (flag value) ===")
        send(sock, "CONFIG", "GET", "appendfsync")     # ('ARRAY', [('BULK', 'appendfsync'), ('BULK', 'always')])

        print("\n=== AOF Stage2 Test 5: CONFIG GET dir (flag or default) ===")
        send(sock, "CONFIG", "GET", "dir")             # ('ARRAY', [('BULK', 'dir'), ('BULK', '<flag or user.dir>')])

        print("\n=== AOF Stage2 Test 6: Case-insensitive param ===")
        send(sock, "CONFIG", "GET", "APPENDONLY")      # ('ARRAY', [('BULK', 'appendonly'), ('BULK', 'yes')])

        print("\n=== AOF Stage2 Test 7: Unknown param → empty array ===")
        send(sock, "CONFIG", "GET", "unknown_aof_param")  # ('ARRAY', [])

        print("\n=== AOF Stage2 Test 8: Regression — RDB config still works ===")
        send(sock, "CONFIG", "GET", "dbfilename")      # ('ARRAY', [('BULK', 'dbfilename'), ('BULK', '<flag or dump.rdb>')])

        print("\n=== AOF Stage2 Test 9: Regression — PING/SET/GET ===")
        key = f"{prefix}_k"
        send(sock, "PING")                             # ('SIMPLE', 'PONG')
        send(sock, "SET", key, "v")                    # ('SIMPLE', 'OK')
        send(sock, "GET", key)                         # ('BULK', 'v')
def run_aof_stage3_tests(host, port):
    """AOF stage 3 — append-only directory created at startup."""
    prefix = f"aof3_{time.time_ns()}"

    import os

    # Server --dir . → current working directory
    server_dir = os.getcwd()
    expected_aof_dir = os.path.join(server_dir, "appendonlydir")

    print("\n=== AOF Stage3 Test 1: Append-only directory exists ===")
    print(f"Checking: {expected_aof_dir}")
    print(f"Exists: {os.path.isdir(expected_aof_dir)}")   # True

    with socket.create_connection((host, port), timeout=5) as sock:
        print("\n=== AOF Stage3 Test 2: Server responsive after dir create ===")
        send(sock, "PING")                             # ('SIMPLE', 'PONG')

        print("\n=== AOF Stage3 Test 3: CONFIG GET appendonly ===")
        send(sock, "CONFIG", "GET", "appendonly")      # ('ARRAY', [('BULK', 'appendonly'), ('BULK', 'yes')])

        print("\n=== AOF Stage3 Test 4: CONFIG GET appenddirname ===")
        send(sock, "CONFIG", "GET", "appenddirname")   # ('ARRAY', [('BULK', 'appenddirname'), ('BULK', 'appendonlydir')])

        print("\n=== AOF Stage3 Test 5: Regression — SET/GET ===")
        key = f"{prefix}_k"
        send(sock, "SET", key, "v")                    # ('SIMPLE', 'OK')
        send(sock, "GET", key)                         # ('BULK', 'v')


def run_aof_stage4_tests(host, port):
    """AOF stage 4 — append-only file created at startup."""
    prefix = f"aof4_{time.time_ns()}"

    import os

    # Server --dir . → current working directory
    server_dir = os.getcwd()
    expected_aof_dir = os.path.join(server_dir, "appendonlydir")
    expected_aof_file = os.path.join(expected_aof_dir, "appendonly.aof.1.incr.aof")

    print("\n=== AOF Stage4 Test 1: Append-only directory exists ===")
    print(f"Dir: {expected_aof_dir}  Exists: {os.path.isdir(expected_aof_dir)}")   # True

    print("\n=== AOF Stage4 Test 2: Append-only file exists ===")
    print(f"File: {expected_aof_file}  Exists: {os.path.isfile(expected_aof_file)}")  # True

    print("\n=== AOF Stage4 Test 3: File is empty ===")
    if os.path.isfile(expected_aof_file):
        print(f"File size: {os.path.getsize(expected_aof_file)} bytes")   # 0

    with socket.create_connection((host, port), timeout=5) as sock:
        print("\n=== AOF Stage4 Test 4: Server responsive ===")
        send(sock, "PING")                             # ('SIMPLE', 'PONG')

        print("\n=== AOF Stage4 Test 5: CONFIG GET appendfilename ===")
        send(sock, "CONFIG", "GET", "appendfilename")  # ('ARRAY', [('BULK', 'appendfilename'), ('BULK', 'appendonly.aof')])

        print("\n=== AOF Stage4 Test 6: Regression — SET/GET ===")
        key = f"{prefix}_k"
        send(sock, "SET", key, "v")                    # ('SIMPLE', 'OK')
        send(sock, "GET", key)                         # ('BULK', 'v')
def run_aof_stage5_tests(host, port):
    """AOF stage 5 — manifest file created at startup."""
    prefix = f"aof5_{time.time_ns()}"

    import os

    # Server --dir . → current working directory
    server_dir = os.getcwd()
    expected_aof_dir = os.path.join(server_dir, "appendonlydir")
    expected_aof_file = os.path.join(expected_aof_dir, "appendonly.aof.1.incr.aof")
    expected_manifest = os.path.join(expected_aof_dir, "appendonly.aof.manifest")

    print("\n=== AOF Stage5 Test 1: Directory exists ===")
    print(f"Dir: {expected_aof_dir}  Exists: {os.path.isdir(expected_aof_dir)}")   # True

    print("\n=== AOF Stage5 Test 2: AOF file exists ===")
    print(f"File: {expected_aof_file}  Exists: {os.path.isfile(expected_aof_file)}")  # True

    print("\n=== AOF Stage5 Test 3: Manifest file exists ===")
    print(f"Manifest: {expected_manifest}  Exists: {os.path.isfile(expected_manifest)}")  # True

    print("\n=== AOF Stage5 Test 4: Manifest content ===")
    if os.path.isfile(expected_manifest):
        with open(expected_manifest, "r") as f:
            content = f.read()
        print(f"Content: {content!r}")   # 'file appendonly.aof.1.incr.aof seq 1 type i\n'
        expected = "file appendonly.aof.1.incr.aof seq 1 type i\n"
        print(f"Matches: {content == expected}")   # True

    with socket.create_connection((host, port), timeout=5) as sock:
        print("\n=== AOF Stage5 Test 5: Server responsive ===")
        send(sock, "PING")                             # ('SIMPLE', 'PONG')

        print("\n=== AOF Stage5 Test 6: CONFIG GET appendfilename ===")
        send(sock, "CONFIG", "GET", "appendfilename")  # ('ARRAY', [('BULK', 'appendfilename'), ('BULK', 'appendonly.aof')])

        print("\n=== AOF Stage5 Test 7: Regression — SET/GET ===")
        key = f"{prefix}_k"
        send(sock, "SET", key, "v")                    # ('SIMPLE', 'OK')
        send(sock, "GET", key)                         # ('BULK', 'v')
def run_aof_stage6_tests(host, port):
    """AOF stage 6 — single write command appended (manifest file, RESP format)."""
    prefix = f"aof6_{time.time_ns()}"
    key = f"{prefix}_foo"
    value = "100"

    import os

    server_dir = os.getcwd()
    aof_dir = os.path.join(server_dir, "appendonlydir")
    manifest = os.path.join(aof_dir, "appendonly.aof.manifest")

    # Read manifest to find the actual AOF file
    aof_file_name = None
    if os.path.isfile(manifest):
        with open(manifest, "r") as f:
            for line in f:
                parts = line.strip().split()
                if len(parts) >= 6 and parts[0] == "file" and parts[5] == "i":
                    aof_file_name = parts[1]
                    break
    aof_file = os.path.join(aof_dir, aof_file_name) if aof_file_name else None

    print("\n=== AOF Stage6 Test 1: Manifest active file name ===")
    print(f"Manifest: {manifest}  Exists: {os.path.isfile(manifest)}")
    print(f"Active AOF file: {aof_file_name}")

    print("\n=== AOF Stage6 Test 2: AOF file exists ===")
    if aof_file:
        print(f"File: {aof_file}  Exists: {os.path.isfile(aof_file)}")   # True

    with socket.create_connection((host, port), timeout=5) as sock:
        print("\n=== AOF Stage6 Test 3: SET command ===")
        send(sock, "SET", key, value)                # ('SIMPLE', 'OK')

        print("\n=== AOF Stage6 Test 4: AOF file contains RESP-encoded command ===")
        if aof_file and os.path.isfile(aof_file):
            with open(aof_file, "rb") as f:
                content = f.read()
            expected = f"*3\r\n$3\r\nSET\r\n$3\r\n{key}\r\n$3\r\n{value}\r\n".encode()
            print(f"Content: {content!r}")
            print(f"Contains expected: {expected in content}")   # True

        print("\n=== AOF Stage6 Test 5: GET still works (read — not in AOF) ===")
        send(sock, "GET", key)                       # ('BULK', '100')

        print("\n=== AOF Stage6 Test 6: Second SET appends (not truncate) ===")
        key2 = f"{prefix}_bar"
        send(sock, "SET", key2, "200")               # ('SIMPLE', 'OK')
        if aof_file and os.path.isfile(aof_file):
            with open(aof_file, "rb") as f:
                content = f.read()
            expected2 = f"*3\r\n$3\r\nSET\r\n$3\r\n{key2}\r\n$3\r\n200\r\n".encode()
            print(f"Second command appended: {expected2 in content}")   # True
def run_aof_stage7_tests(host, port):
    """AOF stage 7 — multiple write commands appended in order."""
    prefix = f"aof7_{time.time_ns()}"
    key1 = f"{prefix}_foo"
    key2 = f"{prefix}_bar"

    import os

    server_dir = os.getcwd()
    aof_dir = os.path.join(server_dir, "appendonlydir")
    manifest = os.path.join(aof_dir, "appendonly.aof.manifest")

    # Read manifest to find the actual AOF file
    aof_file_name = None
    if os.path.isfile(manifest):
        with open(manifest, "r") as f:
            for line in f:
                parts = line.strip().split()
                if len(parts) >= 6 and parts[0] == "file" and parts[5] == "i":
                    aof_file_name = parts[1]
                    break
    aof_file = os.path.join(aof_dir, aof_file_name) if aof_file_name else None

    print("\n=== AOF Stage7 Test 1: Manifest active file ===")
    print(f"Active AOF file: {aof_file_name}")
    print(f"Exists: {os.path.isfile(aof_file) if aof_file else False}")

    with socket.create_connection((host, port), timeout=5) as sock:
        print("\n=== AOF Stage7 Test 2: First SET ===")
        send(sock, "SET", key1, "100")               # ('SIMPLE', 'OK')

        print("\n=== AOF Stage7 Test 3: Second SET ===")
        send(sock, "SET", key2, "200")               # ('SIMPLE', 'OK')

        print("\n=== AOF Stage7 Test 4: Both commands in AOF, in order ===")
        if aof_file and os.path.isfile(aof_file):
            with open(aof_file, "rb") as f:
                content = f.read()
            expected1 = f"*3\r\n$3\r\nSET\r\n$3\r\n{key1}\r\n$3\r\n100\r\n".encode()
            expected2 = f"*3\r\n$3\r\nSET\r\n$3\r\n{key2}\r\n$3\r\n200\r\n".encode()
            print(f"Content: {content!r}")
            print(f"First command present: {expected1 in content}")   # True
            print(f"Second command present: {expected2 in content}")  # True
            # Order check: first before second
            idx1 = content.find(expected1)
            idx2 = content.find(expected2)
            print(f"Order correct (first before second): {0 <= idx1 < idx2}")   # True

        print("\n=== AOF Stage7 Test 5: Read command NOT in AOF ===")
        send(sock, "GET", key1)                      # ('BULK', '100')
        if aof_file and os.path.isfile(aof_file):
            with open(aof_file, "rb") as f:
                content = f.read()
            get_encoded = f"*2\r\n$3\r\nGET\r\n$3\r\n{key1}\r\n".encode()
            print(f"GET not in AOF: {get_encoded not in content}")   # True

        print("\n=== AOF Stage7 Test 6: Third SET appends (order preserved) ===")
        key3 = f"{prefix}_baz"
        send(sock, "SET", key3, "300")               # ('SIMPLE', 'OK')
        if aof_file and os.path.isfile(aof_file):
            with open(aof_file, "rb") as f:
                content = f.read()
            expected3 = f"*3\r\n$3\r\nSET\r\n$3\r\n{key3}\r\n$3\r\n300\r\n".encode()
            print(f"Third command appended: {expected3 in content}")   # True

def run_aof_stage8_tests(host, port):
    """AOF stage 8 — only write commands logged (filter read commands)."""
    prefix = f"aof8_{time.time_ns()}"
    key1 = f"{prefix}_foo"
    key2 = f"{prefix}_bar"

    import os

    server_dir = os.getcwd()
    aof_dir = os.path.join(server_dir, "appendonlydir")
    manifest = os.path.join(aof_dir, "appendonly.aof.manifest")

    # Read manifest to find the actual AOF file
    aof_file_name = None
    if os.path.isfile(manifest):
        with open(manifest, "r") as f:
            for line in f:
                parts = line.strip().split()
                if len(parts) >= 6 and parts[0] == "file" and parts[5] == "i":
                    aof_file_name = parts[1]
                    break
    aof_file = os.path.join(aof_dir, aof_file_name) if aof_file_name else None

    print("\n=== AOF Stage8 Test 1: Manifest active file ===")
    print(f"Active AOF file: {aof_file_name}")

    with socket.create_connection((host, port), timeout=5) as sock:
        print("\n=== AOF Stage8 Test 2: SET foo 1 (write) ===")
        send(sock, "SET", key1, "1")                 # ('SIMPLE', 'OK')

        print("\n=== AOF Stage8 Test 3: GET foo (read — not logged) ===")
        send(sock, "GET", key1)                      # ('BULK', '1')

        print("\n=== AOF Stage8 Test 4: PING (read — not logged) ===")
        send(sock, "PING")                           # ('SIMPLE', 'PONG')

        print("\n=== AOF Stage8 Test 5: ECHO hello (read — not logged) ===")
        send(sock, "ECHO", "hello")                  # ('BULK', 'hello')

        print("\n=== AOF Stage8 Test 6: CONFIG GET dir (read — not logged) ===")
        send(sock, "CONFIG", "GET", "dir")           # ('ARRAY', [('BULK', 'dir'), ('BULK', '...')])

        print("\n=== AOF Stage8 Test 7: SET bar 2 (write) ===")
        send(sock, "SET", key2, "2")                 # ('SIMPLE', 'OK')

        print("\n=== AOF Stage8 Test 8: AOF contains only write commands, in order ===")
        if aof_file and os.path.isfile(aof_file):
            with open(aof_file, "rb") as f:
                content = f.read()
            print(f"Content: {content!r}")
            expected1 = f"*3\r\n$3\r\nSET\r\n$3\r\n{key1}\r\n$1\r\n1\r\n".encode()
            expected2 = f"*3\r\n$3\r\nSET\r\n$3\r\n{key2}\r\n$1\r\n2\r\n".encode()
            print(f"SET foo present: {expected1 in content}")   # True
            print(f"SET bar present: {expected2 in content}")   # True
            idx1 = content.find(expected1)
            idx2 = content.find(expected2)
            print(f"Order correct: {0 <= idx1 < idx2}")         # True

        print("\n=== AOF Stage8 Test 9: No read-command bytes in AOF ===")
        if aof_file and os.path.isfile(aof_file):
            with open(aof_file, "rb") as f:
                content = f.read()
            get_bytes = b"GET"
            ping_bytes = b"PING"
            echo_bytes = b"ECHO"
            config_bytes = b"CONFIG"
            print(f"GET not in AOF: {get_bytes not in content}")      # True
            print(f"PING not in AOF: {ping_bytes not in content}")    # True
            print(f"ECHO not in AOF: {echo_bytes not in content}")    # True
            print(f"CONFIG not in AOF: {config_bytes not in content}")  # True
def run_aof_stage9_tests(host, port):
    """AOF stage 9 — replay AOF on startup."""
    import os, re

    server_dir = os.getcwd()
    aof_dir = os.path.join(server_dir, "appendonlydir")
    manifest = os.path.join(aof_dir, "appendonly.aof.manifest")

    aof_file_name = None
    if os.path.isfile(manifest):
        with open(manifest, "r") as f:
            for line in f:
                parts = line.strip().split()
                if len(parts) >= 6 and parts[0] == "file" and parts[5] == "i":
                    aof_file_name = parts[1]
                    break

    key = value = None
    if aof_file_name:
        aof_file = os.path.join(aof_dir, aof_file_name)
        if os.path.isfile(aof_file):
            with open(aof_file, "rb") as f:
                content = f.read().decode("utf-8", errors="ignore")
            m = re.search(r'\*3\r\n\$3\r\nSET\r\n\$(\d+)\r\n(.+?)\r\n\$(\d+)\r\n(.+?)\r\n', content)
            if m:
                key = m.group(2)
                value = m.group(4)
                print(f"Parsed from AOF: key={key}, value={value}")

    with socket.create_connection((host, port), timeout=5) as sock:
        print("\n=== AOF Stage9 Test 1: GET replayed key ===")
        if key:
            send(sock, "GET", key)                   # ('BULK', value)
        else:
            print("No SET found in AOF — skip")

        print("\n=== AOF Stage9 Test 2: SET after replay appends ===")
        newkey = f"aof9_{time.time_ns()}_k"
        send(sock, "SET", newkey, "newval")          # ('SIMPLE', 'OK')
        send(sock, "GET", newkey)                    # ('BULK', 'newval')

        print("\n=== AOF Stage9 Test 3: Regression ===")
        send(sock, "PING")                           # ('SIMPLE', 'PONG')
        send(sock, "ECHO", "hi")                     # ('BULK', 'hi')
def run_pubsub_stage1_tests(host, port):
    """Pub/Sub stage 1 — SUBSCRIBE command."""
    prefix = f"pubsub1_{time.time_ns()}"
    channel = f"{prefix}_mychan"

    with socket.create_connection((host, port), timeout=5) as sock:
        print("\n=== PubSub Stage1 Test 1: SUBSCRIBE single channel ===")
        send(sock, "SUBSCRIBE", channel)
        # ('ARRAY', [('BULK', 'subscribe'), ('BULK', channel), ('INTEGER', 1)])

        print("\n=== PubSub Stage1 Test 2: SUBSCRIBE multiple channels ===")
        ch1 = f"{prefix}_ch1"
        ch2 = f"{prefix}_ch2"
        send(sock, "SUBSCRIBE", ch1, ch2)
        # Two arrays:
        # ('ARRAY', [('BULK', 'subscribe'), ('BULK', ch1), ('INTEGER', 2)])
        # ('ARRAY', [('BULK', 'subscribe'), ('BULK', ch2), ('INTEGER', 3)])

        print("\n=== PubSub Stage1 Test 3: SUBSCRIBE no args → error ===")
        with socket.create_connection((host, port), timeout=5) as sock2:
            send(sock2, "SUBSCRIBE")
            # ('ERROR', "ERR wrong number of arguments for 'subscribe' command")

        print("\n=== PubSub Stage1 Test 4: Regression — PING/ECHO ===")
        with socket.create_connection((host, port), timeout=5) as sock3:
            send(sock3, "PING")                  # ('SIMPLE', 'PONG')
            send(sock3, "ECHO", "hi")            # ('BULK', 'hi')  
def run_pubsub_stage2_tests(host, port):
    """Pub/Sub stage 2 — multiple SUBSCRIBE commands, per-client count."""
    prefix = f"pubsub2_{time.time_ns()}"

    print("\n=== PubSub Stage2 Test 1: Multiple SUBSCRIBE on same connection ===")
    with socket.create_connection((host, port), timeout=5) as sock:
        send(sock, "SUBSCRIBE", f"{prefix}_foo")
        # ('ARRAY', [('BULK', 'subscribe'), ('BULK', f'{prefix}_foo'), ('INTEGER', 1)])

        send(sock, "SUBSCRIBE", f"{prefix}_bar")
        # ('ARRAY', [('BULK', 'subscribe'), ('BULK', f'{prefix}_bar'), ('INTEGER', 2)])

        print("\n=== PubSub Stage2 Test 2: Duplicate SUBSCRIBE (count same) ===")
        send(sock, "SUBSCRIBE", f"{prefix}_bar")
        # ('ARRAY', [('BULK', 'subscribe'), ('BULK', f'{prefix}_bar'), ('INTEGER', 2)])

        send(sock, "SUBSCRIBE", f"{prefix}_foo")
        # ('ARRAY', [('BULK', 'subscribe'), ('BULK', f'{prefix}_foo'), ('INTEGER', 2)])

    print("\n=== PubSub Stage2 Test 3: Per-client count (two clients) ===")
    sock_a = socket.create_connection((host, port), timeout=5)
    sock_b = socket.create_connection((host, port), timeout=5)

    send(sock_a, "SUBSCRIBE", f"{prefix}_ca1")      # ('INTEGER', 1)
    send(sock_b, "SUBSCRIBE", f"{prefix}_cb1")      # ('INTEGER', 1)
    send(sock_a, "SUBSCRIBE", f"{prefix}_ca2")      # ('INTEGER', 2) — A ka apna
    send(sock_b, "SUBSCRIBE", f"{prefix}_cb2")      # ('INTEGER', 2) — B ka apna
    send(sock_a, "SUBSCRIBE", f"{prefix}_cb1")      # ('INTEGER', 3) — A ne B ka channel bhi subscribe

    sock_a.close()
    sock_b.close()

    print("\n=== PubSub Stage2 Test 4: Multiple channels in one SUBSCRIBE ===")
    with socket.create_connection((host, port), timeout=5) as sock:
        sock.sendall(encode_resp("SUBSCRIBE", f"{prefix}_m1", f"{prefix}_m2", f"{prefix}_m3"))
        print(decode_resp(sock))    # ('ARRAY', [('BULK', 'subscribe'), ('BULK', m1), ('INTEGER', 1)])
        print(decode_resp(sock))    # ('ARRAY', [('BULK', 'subscribe'), ('BULK', m2), ('INTEGER', 2)])
        print(decode_resp(sock))    # ('ARRAY', [('BULK', 'subscribe'), ('BULK', m3), ('INTEGER', 3)])

    print("\n=== PubSub Stage2 Test 5: Regression — PING/ECHO (new connection) ===")
    with socket.create_connection((host, port), timeout=5) as sock:
        send(sock, "PING")          # ('SIMPLE', 'PONG')
        send(sock, "ECHO", "hi")    # ('BULK', 'hi')      
def run_pubsub_stage3_tests(host, port):
    """Pub/Sub stage 3 — subscribed mode restrictions."""
    prefix = f"pubsub3_{time.time_ns()}"
    channel = f"{prefix}_foo"

    with socket.create_connection((host, port), timeout=5) as sock:
        print("\n=== PubSub Stage3 Test 1: SUBSCRIBE enters subscribed mode ===")
        send(sock, "SUBSCRIBE", channel)
        # ('ARRAY', [('BULK', 'subscribe'), ('BULK', channel), ('INTEGER', 1)])

        print("\n=== PubSub Stage3 Test 2: SET (not allowed) → error ===")
        send(sock, "SET", "key", "value")
        # ('ERROR', "ERR Can't execute 'set': ...")

        print("\n=== PubSub Stage3 Test 3: GET (not allowed) → error ===")
        send(sock, "GET", "key")
        # ('ERROR', "ERR Can't execute 'get': ...")

        print("\n=== PubSub Stage3 Test 4: ECHO (not allowed) → error ===")
        send(sock, "ECHO", "hey")
        # ('ERROR', "ERR Can't execute 'echo': ...")

        print("\n=== PubSub Stage3 Test 5: SUBSCRIBE (allowed) → normal response ===")
        send(sock, "SUBSCRIBE", f"{prefix}_bar")
        # ('ARRAY', [('BULK', 'subscribe'), ('BULK', f'{prefix}_bar'), ('INTEGER', 2)])

        print("\n=== PubSub Stage3 Test 6: PING (allowed) → response ===")
        send(sock, "PING")
        # Stage 3: normal +PONG (special response aage ka stage)

        print("\n=== PubSub Stage3 Test 7: New client — normal mode works ===")
        with socket.create_connection((host, port), timeout=5) as sock2:
            send(sock2, "SET", "k", "v")          # ('SIMPLE', 'OK')
            send(sock2, "GET", "k")               # ('BULK', 'v')
            send(sock2, "PING")                    # ('SIMPLE', 'PONG')    
def run_pubsub_stage4_tests(host, port):
    """Pub/Sub stage 4 — PING in subscribed mode → ["pong", ""]."""
    prefix = f"pubsub4_{time.time_ns()}"
    channel = f"{prefix}_foo"

    print("\n=== PubSub Stage4 Test 1: SUBSCRIBE → subscribed mode ===")
    with socket.create_connection((host, port), timeout=5) as sock:
        send(sock, "SUBSCRIBE", channel)
        # ('ARRAY', [('BULK', 'subscribe'), ('BULK', channel), ('INTEGER', 1)])

        print("\n=== PubSub Stage4 Test 2: PING in subscribed mode ===")
        send(sock, "PING")
        # ('ARRAY', [('BULK', 'pong'), ('BULK', '')])

        print("\n=== PubSub Stage4 Test 3: PING again (still subscribed) ===")
        send(sock, "PING")
        # ('ARRAY', [('BULK', 'pong'), ('BULK', '')])

    print("\n=== PubSub Stage4 Test 4: PING in normal mode → +PONG ===")
    with socket.create_connection((host, port), timeout=5) as sock2:
        send(sock2, "PING")
        # ('SIMPLE', 'PONG')

    print("\n=== PubSub Stage4 Test 5: Regression — normal commands work ===")
    with socket.create_connection((host, port), timeout=5) as sock3:
        send(sock3, "PING")             # ('SIMPLE', 'PONG')
        send(sock3, "SET", "k", "v")    # ('SIMPLE', 'OK')
        send(sock3, "GET", "k")         # ('BULK', 'v')
        send(sock3, "ECHO", "hi")       # ('BULK', 'hi') 
               
def run_pubsub_stage5_tests(host, port):
    """Pub/Sub stage 5 — PUBLISH returns subscriber count."""
    prefix = f"pubsub5_{time.time_ns()}"

    print("\n=== PubSub Stage5 Test 1: Setup — 3 clients subscribe ===")
    sock1 = socket.create_connection((host, port), timeout=5)
    sock2 = socket.create_connection((host, port), timeout=5)
    sock3 = socket.create_connection((host, port), timeout=5)

    send(sock1, "SUBSCRIBE", f"{prefix}_foo")
    # ('ARRAY', [('BULK', 'subscribe'), ('BULK', f'{prefix}_foo'), ('INTEGER', 1)])

    send(sock2, "SUBSCRIBE", f"{prefix}_bar")
    # ('ARRAY', [('BULK', 'subscribe'), ('BULK', f'{prefix}_bar'), ('INTEGER', 1)])

    send(sock3, "SUBSCRIBE", f"{prefix}_bar")
    # ('ARRAY', [('BULK', 'subscribe'), ('BULK', f'{prefix}_bar'), ('INTEGER', 1)])

    print("\n=== PubSub Stage5 Test 2: PUBLISH bar → 2 subscribers ===")
    with socket.create_connection((host, port), timeout=5) as sock_pub:
        send(sock_pub, "PUBLISH", f"{prefix}_bar", "msg")
        # ('INTEGER', 2)

    print("\n=== PubSub Stage5 Test 3: PUBLISH foo → 1 subscriber ===")
    with socket.create_connection((host, port), timeout=5) as sock_pub:
        send(sock_pub, "PUBLISH", f"{prefix}_foo", "msg")
        # ('INTEGER', 1)

    print("\n=== PubSub Stage5 Test 4: PUBLISH unknown channel → 0 ===")
    with socket.create_connection((host, port), timeout=5) as sock_pub:
        send(sock_pub, "PUBLISH", f"{prefix}_unknown", "msg")
        # ('INTEGER', 0)

    print("\n=== PubSub Stage5 Test 5: PUBLISH args validation ===")
    with socket.create_connection((host, port), timeout=5) as sock_pub:
        send(sock_pub, "PUBLISH")
        # ('ERROR', "ERR wrong number of arguments for 'publish' command")
        send(sock_pub, "PUBLISH", f"{prefix}_foo")
        # ('ERROR', "ERR wrong number of arguments for 'publish' command")
        send(sock_pub, "PUBLISH", f"{prefix}_foo", "msg", "extra")
        # ('ERROR', "ERR wrong number of arguments for 'publish' command")

    print("\n=== PubSub Stage5 Test 6: Regression — normal commands ===")
    with socket.create_connection((host, port), timeout=5) as sock_normal:
        send(sock_normal, "PING")                   # ('SIMPLE', 'PONG')
        send(sock_normal, "SET", f"{prefix}_k", "v") # ('SIMPLE', 'OK')
        send(sock_normal, "GET", f"{prefix}_k")     # ('BULK', 'v')

    sock1.close()
    sock2.close()
    sock3.close()   
              
def run_pubsub_stage6_tests(host, port):
    """Pub/Sub stage 6 — message delivery to subscribed clients."""
    prefix = f"pubsub6_{time.time_ns()}"

    print("\n=== PubSub Stage6 Test 1: Setup — 3 clients subscribe ===")
    sock1 = socket.create_connection((host, port), timeout=5)
    sock2 = socket.create_connection((host, port), timeout=5)
    sock3 = socket.create_connection((host, port), timeout=5)

    send(sock1, "SUBSCRIBE", f"{prefix}_foo")
    # ('ARRAY', [('BULK', 'subscribe'), ('BULK', f'{prefix}_foo'), ('INTEGER', 1)])

    send(sock2, "SUBSCRIBE", f"{prefix}_foo")
    # ('ARRAY', [('BULK', 'subscribe'), ('BULK', f'{prefix}_foo'), ('INTEGER', 1)])

    send(sock3, "SUBSCRIBE", f"{prefix}_bar")
    # ('ARRAY', [('ARRAY', [('BULK', 'subscribe'), ('BULK', f'{prefix}_bar'), ('INTEGER', 1)])])

    print("\n=== PubSub Stage6 Test 2: PUBLISH foo → deliver to 2 clients ===")
    with socket.create_connection((host, port), timeout=5) as sock_pub:
        send(sock_pub, "PUBLISH", f"{prefix}_foo", "hello")
        # ('INTEGER', 2)

    print("\n=== PubSub Stage6 Test 3: Client 1 receives message ===")
    resp1 = decode_resp(sock1)
    print(resp1)
    # ('ARRAY', [('BULK', 'message'), ('BULK', f'{prefix}_foo'), ('BULK', 'hello')])

    print("\n=== PubSub Stage6 Test 4: Client 2 receives message ===")
    resp2 = decode_resp(sock2)
    print(resp2)
    # ('ARRAY', [('BULK', 'message'), ('BULK', f'{prefix}_foo'), ('BULK', 'hello')])

    print("\n=== PubSub Stage6 Test 5: Client 3 (bar) doesn't receive foo message ===")
    sock3.settimeout(0.5)
    try:
        resp3 = decode_resp(sock3)
        print(f"UNEXPECTED: {resp3}")
    except socket.timeout:
        print("PASS: Client 3 received nothing (timeout)")

    print("\n=== PubSub Stage6 Test 6: PUBLISH bar → deliver to 1 client ===")
    with socket.create_connection((host, port), timeout=5) as sock_pub:
        send(sock_pub, "PUBLISH", f"{prefix}_bar", "world")
        # ('INTEGER', 1)

    print("\n=== PubSub Stage6 Test 7: Client 3 receives bar message ===")
    sock3.settimeout(5)
    resp3 = decode_resp(sock3)
    print(resp3)
    # ('ARRAY', [('BULK', 'message'), ('BULK', f'{prefix}_bar'), ('BULK', 'world')])

    print("\n=== PubSub Stage6 Test 8: PUBLISH unknown channel → 0 ===")
    with socket.create_connection((host, port), timeout=5) as sock_pub:
        send(sock_pub, "PUBLISH", f"{prefix}_unknown", "msg")
        # ('INTEGER', 0)

    sock1.close()
    sock2.close()
    sock3.close()        
def run_pubsub_stage7_tests(host, port):
    """Pub/Sub stage 7 — UNSUBSCRIBE command + delivery stops."""
    prefix = f"pubsub7_{time.time_ns()}"

    print("\n=== PubSub Stage7 Test 1: Setup — 2 clients subscribe ===")
    sock1 = socket.create_connection((host, port), timeout=5)
    sock2 = socket.create_connection((host, port), timeout=5)

    send(sock1, "SUBSCRIBE", f"{prefix}_foo")
    send(sock1, "SUBSCRIBE", f"{prefix}_baz")
    send(sock2, "SUBSCRIBE", f"{prefix}_foo")
    send(sock2, "SUBSCRIBE", f"{prefix}_bar")

    print("\n=== PubSub Stage7 Test 2: PUBLISH foo before unsubscribe ===")
    with socket.create_connection((host, port), timeout=5) as sock_pub:
        send(sock_pub, "PUBLISH", f"{prefix}_foo", "before-unsubscribe")
        # ('INTEGER', 2)

    # Both clients receive
    r1 = decode_resp(sock1)
    r2 = decode_resp(sock2)
    print(f"Client 1: {r1}")   # ('ARRAY', [('BULK','message'), ('BULK',foo), ('BULK','before-unsubscribe')])
    print(f"Client 2: {r2}")

    print("\n=== PubSub Stage7 Test 3: Client 1 UNSUBSCRIBE foo ===")
    send(sock1, "UNSUBSCRIBE", f"{prefix}_foo")
    # ('ARRAY', [('BULK', 'unsubscribe'), ('BULK', f'{prefix}_foo'), ('INTEGER', 1)])

    print("\n=== PubSub Stage7 Test 4: PUBLISH foo after unsubscribe ===")
    with socket.create_connection((host, port), timeout=5) as sock_pub:
        send(sock_pub, "PUBLISH", f"{prefix}_foo", "after-unsubscribe")
        # ('INTEGER', 1) — only Client 2

    # Client 2 receives
    r2 = decode_resp(sock2)
    print(f"Client 2: {r2}")   # ('ARRAY', [('BULK','message'), ('BULK',foo), ('BULK','after-unsubscribe')])

    # Client 1 should NOT receive (timeout)
    sock1.settimeout(0.5)
    try:
        r1 = decode_resp(sock1)
        print(f"UNEXPECTED Client 1: {r1}")
    except socket.timeout:
        print("PASS: Client 1 received nothing (unsubscribed)")

    print("\n=== PubSub Stage7 Test 5: UNSUBSCRIBE not-subscribed channel ===")
    sock1.settimeout(5)
    send(sock1, "UNSUBSCRIBE", f"{prefix}_notsub")
    # ('ARRAY', [('BULK', 'unsubscribe'), ('BULK', f'{prefix}_notsub'), ('INTEGER', 1)]) — count same

    print("\n=== PubSub Stage7 Test 6: Last channel unsubscribe → normal mode ===")
    send(sock1, "UNSUBSCRIBE", f"{prefix}_baz")
    # ('ARRAY', [('BULK', 'unsubscribe'), ('BULK', f'{prefix}_baz'), ('INTEGER', 0)])
    send(sock1, "PING")                               # ('SIMPLE', 'PONG') — normal mode

    print("\n=== PubSub Stage7 Test 7: UNSUBSCRIBE all (no args) ===")
    send(sock2, "UNSUBSCRIBE")
    # Two arrays: ["unsubscribe", foo, 1], ["unsubscribe", bar, 0]  (order may vary)

    sock1.close()
    sock2.close()                   
def run_zset_stage1_tests(host, port):
    """Sorted Sets stage 1 — ZADD command."""
    prefix = f"zset1_{time.time_ns()}"
    key = f"{prefix}_scores"

    with socket.create_connection((host, port), timeout=5) as sock:
        print("\n=== SortedSet Stage1 Test 1: ZADD new member ===")
        send(sock, "ZADD", key, "8.0", "Sam")
        # ('INTEGER', 1)

        print("\n=== SortedSet Stage1 Test 2: ZADD existing member (update) ===")
        send(sock, "ZADD", key, "8.0", "Sam")
        # ('INTEGER', 0)

        print("\n=== SortedSet Stage1 Test 3: ZADD another new member ===")
        send(sock, "ZADD", key, "9.0", "Roy")
        # ('INTEGER', 1)

        print("\n=== SortedSet Stage1 Test 4: ZADD multiple pairs ===")
        key2 = f"{prefix}_multi"
        send(sock, "ZADD", key2, "1.0", "a", "2.0", "b", "3.0", "c")
        # ('INTEGER', 3)

        print("\n=== SortedSet Stage1 Test 5: ZADD multiple pairs (mixed) ===")
        send(sock, "ZADD", key2, "1.0", "a", "4.0", "d")
        # ('INTEGER', 1)  (a exists, d new)

        print("\n=== SortedSet Stage1 Test 6: ZADD args validation ===")
        send(sock, "ZADD")
        # ('ERROR', "ERR wrong number of arguments for 'zadd' command")
        send(sock, "ZADD", key)
        # ('ERROR', "ERR wrong number of arguments for 'zadd' command")
        send(sock, "ZADD", key, "1.0")
        # ('ERROR', "ERR wrong number of arguments for 'zadd' command")
        send(sock, "ZADD", key, "1.0", "a", "2.0")
        # ('ERROR', "ERR wrong number of arguments for 'zadd' command")

        print("\n=== SortedSet Stage1 Test 7: Regression — SET/GET ===")
        send(sock, "SET", f"{prefix}_k", "v")   # ('SIMPLE', 'OK')
        send(sock, "GET", f"{prefix}_k")        # ('BULK', 'v')      
def main():
    host = "127.0.0.1"
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 6379
    tests = [("BASIC", BASIC), ("STREAMS", STREAMS), ("INCR", INCR),
             ("CONCURRENT_INCR", None), ("XREAD_BLOCK", XREAD_BLOCK),
             ("MULTI", MULTI), ("WATCH", WATCH), ("WATCH_KEYS", WATCH_KEYS),
             ("UNWATCH", UNWATCH), ("CONFIG", CONFIG)]
    failed = []
    for name, script in tests:
        print(f"\n########## {name} ##########")
        try:
            if script is None:
                run_concurrent_incr(host, port)
            else:
                run_steps(host, port, script)
        except (OSError, ValueError) as exc:
            print(f"!!! {name} ruk gaya: {exc!r}")
            failed.append(name)

    # loop ke BAHAR, sirf ek baar
    print("\n########## RDB STAGE 1 ##########")
    try:
        run_rdb_stage1_tests(host, port)
    except (OSError, ValueError) as exc:
        print(f"!!! RDB STAGE 1 ruk gaya: {exc!r}")
        failed.append("RDB STAGE 1")
        
    # loop ke BAHAR, sirf ek baar
    print("\n########## RDB STAGE 2 ##########")
    try:
        run_rdb_stage2_tests(host, port)
    except (OSError, ValueError) as exc:
        print(f"!!! RDB STAGE 2 ruk gaya: {exc!r}")
        failed.append("RDB STAGE 2")
    
    print("\n########## RDB STAGE 3 ##########")
    try:
        run_rdb_stage3_tests(host, port)
    except (OSError, ValueError) as exc:
        print(f"!!! RDB STAGE 3 ruk gaya: {exc!r}")
        failed.append("RDB STAGE 3")
    print("\n########## RDB STAGE 4 ##########")
    try:
        run_rdb_stage4_tests(host, port)
    except (OSError, ValueError) as exc:
        print(f"!!! RDB STAGE 4 ruk gaya: {exc!r}")
        failed.append("RDB STAGE 4")
        
    print("\n########## RDB STAGE 5 ##########")
    try:
        run_rdb_stage5_tests(host, port)
    except (OSError, ValueError) as exc:
        print(f"!!! RDB STAGE 5 ruk gaya: {exc!r}")
        failed.append("RDB STAGE 5")
        
    print("\n########## RDB STAGE 6 ##########")
    try:
        run_rdb_stage6_tests(host, port)
    except (OSError, ValueError) as exc:
        print(f"!!! RDB STAGE 6 ruk gaya: {exc!r}")
        failed.append("RDB STAGE 6")
        
    print("\n########## AOF STAGE 1 ##########")
    try:
        run_aof_stage1_tests(host, port)
    except (OSError, ValueError) as exc:
        print(f"!!! AOF STAGE 1 ruk gaya: {exc!r}")
        failed.append("AOF STAGE 1")
        
    print("\n########## AOF STAGE 2 ##########")
    try:
        run_aof_stage2_tests(host, port)
    except (OSError, ValueError) as exc:
        print(f"!!! AOF STAGE 2 ruk gaya: {exc!r}")
        failed.append("AOF STAGE 2")
        
    print("\n########## AOF STAGE 3 ##########")
    try:
        run_aof_stage3_tests(host, port)
    except (OSError, ValueError) as exc:
        print(f"!!! AOF STAGE 3 ruk gaya: {exc!r}")
        failed.append("AOF STAGE 3")
        
    print("\n########## AOF STAGE 4 ##########")
    try:
        run_aof_stage4_tests(host, port)
    except (OSError, ValueError) as exc:
        print(f"!!! AOF STAGE 4 ruk gaya: {exc!r}")
        failed.append("AOF STAGE 4")
        
    print("\n########## AOF STAGE 5 ##########")
    try:
        run_aof_stage5_tests(host, port)
    except (OSError, ValueError) as exc:
        print(f"!!! AOF STAGE 5 ruk gaya: {exc!r}")
        failed.append("AOF STAGE 5")

    print("\n########## AOF STAGE 6 ##########")
    try:
        run_aof_stage6_tests(host, port)
    except (OSError, ValueError) as exc:
        print(f"!!! AOF STAGE 6 ruk gaya: {exc!r}")
        failed.append("AOF STAGE 6")

    print("\n########## AOF STAGE 7 ##########")
    try:
        run_aof_stage7_tests(host, port)
    except (OSError, ValueError) as exc:
        print(f"!!! AOF STAGE 7 ruk gaya: {exc!r}")
        failed.append("AOF STAGE 7")

    print("\n########## AOF STAGE 8 ##########")
    try:
        run_aof_stage8_tests(host, port)
    except (OSError, ValueError) as exc:
        print(f"!!! AOF STAGE 8 ruk gaya: {exc!r}")
        failed.append("AOF STAGE 8")

    print("\n########## AOF STAGE 9 ##########")
    try:
        run_aof_stage9_tests(host, port)
    except (OSError, ValueError) as exc:
        print(f"!!! AOF STAGE 9 ruk gaya: {exc!r}")
        failed.append("AOF STAGE 9")

    print("\n########## pub/sub STAGE 1 ##########")
    try:
        run_pubsub_stage1_tests(host, port)
    except (OSError, ValueError) as exc:
        print(f"!!! pub/sub STAGE 1 ruk gaya: {exc!r}")
        failed.append("pub/sub STAGE 1")

    print("\n########## pub/sub STAGE 2 ##########")
    try:
        run_pubsub_stage2_tests(host, port)
    except (OSError, ValueError) as exc:
        print(f"!!! pub/sub STAGE 2 ruk gaya: {exc!r}")
        failed.append("pub/sub STAGE 2")

    print("\n########## pub/sub STAGE 3 ##########")
    try:
        run_pubsub_stage3_tests(host, port)
    except (OSError, ValueError) as exc:
        print(f"!!! pub/sub STAGE 3 ruk gaya: {exc!r}")
        failed.append("pub/sub STAGE 3")

    print("\n########## pub/sub STAGE 4 ##########")
    try:
        run_pubsub_stage4_tests(host, port)
    except (OSError, ValueError) as exc:
        print(f"!!! pub/sub STAGE 4 ruk gaya: {exc!r}")
        failed.append("pub/sub STAGE 4")

    print(f"\nDone. Ruke hue groups: {failed or 'koi nahi'}")

    print("\n########## pub/sub STAGE 5 ##########")
    try:
        run_pubsub_stage5_tests(host, port)
    except (OSError, ValueError) as exc:
        print(f"!!! pub/sub STAGE 5 ruk gaya: {exc!r}")
        failed.append("pub/sub STAGE 5")
        
    print("\n########## pub/sub STAGE 6 ##########")
    try:
        run_pubsub_stage6_tests(host, port)
    except (OSError, ValueError) as exc:
        print(f"!!! pub/sub STAGE 6 ruk gaya: {exc!r}")
        failed.append("pub/sub STAGE 6")

    print("\n########## pub/sub STAGE 7 ##########")
    try:
        run_pubsub_stage7_tests(host, port)
    except (OSError, ValueError) as exc:
        print(f"!!! pub/sub STAGE 7 ruk gaya: {exc!r}")
        failed.append("pub/sub STAGE 7")
        
    print("\n########## sortedSets STAGE 1 ##########")
    try:
        run_zset_stage1_tests(host, port)
    except (OSError, ValueError) as exc:
        print(f"!!! sortedSets STAGE 1 ruk gaya: {exc!r}")
        failed.append("sortedSets STAGE 1")

    print(f"\nDone. Ruke hue groups: {failed or 'koi nahi'}")

if __name__ == "__main__":
    main()
    
# your_program.sh --dir . --appendonly yes --appenddirname appendonlydir --appendfilename appendonly.aof --appendfsync everysec