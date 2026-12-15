# Passive recorder of MDP3 multicast groups: [u64 utc ns][u8 kind][u16 len][bytes] per datagram; kind 0 incremental, 1 snapshot,
# 2 order-level (MBO) snapshot. The snapshot groups are optional: a B-feed recorder can take the incremental alone.
# The time is the packet's arrival as the adapter stamped it when it does (hardware receive stamps), else as the kernel took it
# off the adapter: never the moment this script read it, which a burst read together would blur by tens of microseconds. The
# adapter's timestamping setting is left as it is; the closing line says which stamps were recorded.
# Usage: capture.py <interfaceIp> <seconds> <out> <incGroup> <incPort> [<snapGroup> <snapPort> [<mboSnapGroup> <mboSnapPort>]]
import select, socket, struct, sys, time

SO_TIMESTAMPING = 37
SOF_TIMESTAMPING_RX_HARDWARE = 1 << 2
SOF_TIMESTAMPING_RX_SOFTWARE = 1 << 3
SOF_TIMESTAMPING_SOFTWARE = 1 << 4
SOF_TIMESTAMPING_RAW_HARDWARE = 1 << 6

iface, seconds, out = sys.argv[1], float(sys.argv[2]), sys.argv[3]
groups = [(kind, sys.argv[index], int(sys.argv[index + 1])) for kind, index in enumerate(range(4, len(sys.argv) - 1, 2))]
socks = []
for kind, group, port in groups:
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 64 << 20)
    s.setsockopt(socket.SOL_SOCKET, SO_TIMESTAMPING, SOF_TIMESTAMPING_RX_HARDWARE | SOF_TIMESTAMPING_RAW_HARDWARE | SOF_TIMESTAMPING_RX_SOFTWARE | SOF_TIMESTAMPING_SOFTWARE)
    s.bind((group, port))
    s.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, socket.inet_aton(group) + socket.inet_aton(iface))
    s.setblocking(False); socks.append((kind, s))
counts = [0, 0, 0]
stamps = {'hardware': 0, 'kernel': 0, 'read': 0}
with open(out, 'wb') as f:
    end = time.time() + seconds
    while time.time() < end:
        ready, _, _ = select.select([s for _, s in socks], [], [], 0.5)
        for kind, s in socks:
            if s in ready:
                while True:
                    try: data, ancillary, _, _ = s.recvmsg(65536, 256)
                    except BlockingIOError: break
                    arrived = 0
                    for level, kindOfData, payload in ancillary:
                        if level == socket.SOL_SOCKET and kindOfData == SO_TIMESTAMPING and len(payload) >= 48:
                            softwareNanos = struct.unpack_from('<qq', payload, 0)   # timespec 0: the kernel's receive time
                            hardware = struct.unpack_from('<qq', payload, 32)       # timespec 2: the adapter's raw stamp
                            if hardware[0] or hardware[1]:
                                arrived = hardware[0] * 1_000_000_000 + hardware[1]; stamps['hardware'] += 1
                            elif softwareNanos[0] or softwareNanos[1]:
                                arrived = softwareNanos[0] * 1_000_000_000 + softwareNanos[1]; stamps['kernel'] += 1
                    if not arrived:
                        arrived = time.time_ns(); stamps['read'] += 1
                    f.write(struct.pack('<QBH', arrived, kind, len(data)) + data); counts[kind] += 1
print('captured incremental', counts[0], 'snapshot', counts[1], 'order snapshot', counts[2], '; arrival stamps:', ', '.join(f'{name} {count}' for name, count in stamps.items()))
