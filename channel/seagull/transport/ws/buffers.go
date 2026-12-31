package ws

import "github.com/v-grabko1999/seagull-rpc/channel/seagull/driver"

func (r *wsRuntime) Buffers(h driver.Host) driver.Pool {
	return driver.NewPool(h, r.Bootstrap, r.config.MaxStreamConnections, r.config.StreamIdleTimeout)
}
