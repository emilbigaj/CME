# Passive recorder of MDP3 multicast groups: [u64 utc ns][u8 kind][u16 len][bytes] per datagram; kind 0 incremental, 1 snapshot.
import socket, struct, sys, time, select
iface, seconds, out = sys.argv[1], float(sys.argv[2]), sys.argv[3]
groups = [(0, sys.argv[4], int(sys.argv[5])), (1, sys.argv[6], int(sys.argv[7]))]
socks = []
for kind, group, port in groups:
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 64 << 20)
    s.bind((group, port))
    s.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, socket.inet_aton(group) + socket.inet_aton(iface))
    s.setblocking(False); socks.append((kind, s))
counts = [0, 0]
with open(out, 'wb') as f:
    end = time.time() + seconds
    while time.time() < end:
        ready, _, _ = select.select([s for _, s in socks], [], [], 0.5)
        for kind, s in socks:
            if s in ready:
                while True:
                    try: data = s.recv(65536)
                    except BlockingIOError: break
                    f.write(struct.pack('<QBH', time.time_ns(), kind, len(data)) + data); counts[kind] += 1
print('captured incremental', counts[0], 'snapshot', counts[1])
