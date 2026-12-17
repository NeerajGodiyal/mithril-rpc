//go:build !linux

package turbine

import (
	"context"
	"net"
)

func (r *UDPReceiver) readPackets(ctx context.Context, conn *net.UDPConn, onRepairSocket bool, telemetry bool, drops *socketDrops) error {
	return r.readPacketsSingle(ctx, conn, onRepairSocket, telemetry, drops)
}
