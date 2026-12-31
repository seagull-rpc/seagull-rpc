package quic

import (
	"errors"
	"sync"

	"github.com/pion/ice/v4"
	"github.com/quic-go/quic-go"
)

type directTransportOwner struct {
	once sync.Once

	agent      *ice.Agent
	packetConn *selectedICEPacketConn
	transport  *quic.Transport
	listener   *quic.Listener
	connection *quic.Conn
	closeErr   error
}

func (owner *directTransportOwner) Close() error {
	owner.once.Do(func() {
		var errs []error
		if owner.connection != nil {
			errs = append(errs, owner.connection.CloseWithError(0, "direct transport closed"))
		}
		if owner.listener != nil {
			errs = append(errs, owner.listener.Close())
		}
		if owner.transport != nil {
			errs = append(errs, owner.transport.Close())
		}
		if owner.packetConn != nil {
			errs = append(errs, owner.packetConn.Close())
		}
		if owner.agent != nil {
			errs = append(errs, owner.agent.Close())
		}
		owner.closeErr = errors.Join(errs...)
	})
	return owner.closeErr
}
