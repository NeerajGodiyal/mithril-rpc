//go:build linux

package turbine

import (
	"context"
	"errors"
	"net"
	"syscall"
	"time"

	"golang.org/x/net/ipv4"
	"golang.org/x/net/ipv6"
)

const turbineReadBatchSize = 64

type batchPacketReader interface {
	ReadBatch(ms []ipv4.Message, flags int) (int, error)
}

func newBatchPacketReader(conn *net.UDPConn) batchPacketReader {
	if conn == nil {
		return nil
	}
	if la, ok := conn.LocalAddr().(*net.UDPAddr); ok && la.IP != nil && la.IP.To4() == nil {
		return ipv6.NewPacketConn(conn)
	}
	return ipv4.NewPacketConn(conn)
}

// readPackets uses Linux recvmmsg(2) via x/net ReadBatch to drain up to 64
// UDP shred datagrams per syscall while preserving per-packet SO_TIMESTAMPNS
// kernel receive timestamps and SO_RXQ_OVFL drop counters.
func (r *UDPReceiver) readPackets(ctx context.Context, conn *net.UDPConn, onRepairSocket bool, telemetry bool, drops *socketDrops) error {
	pconn := newBatchPacketReader(conn)
	if pconn == nil {
		return r.readPacketsSingle(ctx, conn, onRepairSocket, telemetry, drops)
	}
	if telemetry && drops == nil {
		drops = &socketDrops{}
	}

	pktSlab := make([]byte, turbineReadBatchSize*packetDataSize)
	var oobSlab []byte
	if telemetry && receiveControlSize > 0 {
		oobSlab = make([]byte, turbineReadBatchSize*receiveControlSize)
	}
	msgs := make([]ipv4.Message, turbineReadBatchSize)
	for i := range msgs {
		msgs[i].Buffers = [][]byte{pktSlab[i*packetDataSize : (i+1)*packetDataSize]}
		if len(oobSlab) > 0 {
			msgs[i].OOB = oobSlab[i*receiveControlSize : (i+1)*receiveControlSize]
		}
	}

	for {
		n, err := pconn.ReadBatch(msgs, 0)
		if err != nil {
			if errors.Is(err, syscall.EINTR) || errors.Is(err, syscall.EAGAIN) {
				continue
			}
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		if n > 0 {
			nowUnix := time.Now().Unix()
			r.lastPacketUnix.Store(nowUnix)
			for i := 0; i < n; i++ {
				m := &msgs[i]
				addr, _ := m.Addr.(*net.UDPAddr)
				var receivedNanos int64
				if telemetry && m.NN > 0 {
					var dropped uint32
					var haveDrops bool
					receivedNanos, dropped, haveDrops = parseReceiveControl(m.OOB[:m.NN])
					if haveDrops {
						drops.observe(dropped)
					}
				}
				keepGoing := r.processPacketAtWithUnix(ctx, conn, m.Buffers[0][:m.N], addr, onRepairSocket, receivedNanos, nowUnix)
				m.Addr = nil
				m.N = 0
				m.NN = 0
				m.Flags = 0
				if !keepGoing {
					return nil
				}
			}
		}
	}
}
