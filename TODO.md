# Seagull RPC roadmap

## Future peer-to-peer applications

- [ ] Let participants provide and call services at the same time over multiple independent connections.
- [ ] Give participants a persistent identity separate from their session, address, and channel.
- [ ] Add LAN discovery, a signed directory, reconnection, and routing through neighbors. Handle duplicates, loops, and route recalculation.
- [ ] Support multi-hop calls and buffers, direct connections where available, end-to-end confidentiality, and credentials with proof of key possession.
- [ ] Define credential rotation and revocation and the limits for clients that need the virtual layer.

The existing peer calls between clients of a single server remain available. Single-process and distributed server deployments work without peer discovery.
