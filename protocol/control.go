package protocol

import "github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"

// Control coordinates a physical channel change within a logical session.
// Epoch identifies the negotiation to which the message belongs.
type Control struct {
	Kind      string
	ChannelID string
	Profile   string
	Epoch     uint64
	Secret    []byte
	Data      []byte
}

// Version is the standard frame and control protocol version.
const Version = 5

// These control functions establish a session or attach another physical channel.
const (
	// ControlRoute carries a [Control] for route negotiation or migration.
	ControlRoute = drivercontrol.Root + "route"
	// ControlBootstrap carries the client's [BootstrapHello].
	ControlBootstrap = drivercontrol.Root + "bootstrap"
	// ControlReady carries the server's [BootstrapReady].
	ControlReady = drivercontrol.Root + "ready"
	// ControlAttach requests attachment to an existing session.
	ControlAttach = drivercontrol.Root + "attach"
	// ControlAttached confirms attachment to the session.
	ControlAttached = drivercontrol.Root + "attached"
)

// Library-owned correlated internal control methods. Application RPC services
// must not register or use these reserved protocol names.
const (
	// ControlFileExists looks up content by destination and hash.
	ControlFileExists = drivercontrol.Root + "file.exists"
	// ControlFileBegin starts a transfer or returns its current state.
	ControlFileBegin = drivercontrol.Root + "file.begin"
	// ControlFileChunk carries a block at a confirmed offset.
	ControlFileChunk = drivercontrol.Root + "file.chunk"
	// ControlFileFinish commits a completed upload.
	ControlFileFinish = drivercontrol.Root + "file.finish"
	// ControlFileResume advances a transfer to a new generation.
	ControlFileResume = drivercontrol.Root + "file.resume"
	// ControlFileAbort releases an unfinished transfer.
	ControlFileAbort = drivercontrol.Root + "file.abort"

	// ControlSpeedDownload requests a block from the remote endpoint.
	ControlSpeedDownload = drivercontrol.Root + "speedtest.download"
	// ControlSpeedUpload sends a block to the remote endpoint.
	ControlSpeedUpload = drivercontrol.Root + "speedtest.upload"
	// ControlSpeedRun asks the server to measure an active session.
	ControlSpeedRun = drivercontrol.Root + "speedtest.run"
)
