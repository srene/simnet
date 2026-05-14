package simnet

import (
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"sync"
	"time"
)

type DropReason string

const (
	DropReasonUnknownDestination DropReason = "unknown destination"
	DropReasonUnknownSource      DropReason = "unknown source"
	DropReasonFirewalled         DropReason = "Packet firewalled"
)

type OnDrop func(packet *Packet, reason DropReason)

func LogOnDrop(logger *slog.Logger) OnDrop {
	return func(packet *Packet, reason DropReason) {
		logger.Error("Dropping packet", "from", packet.From, "to", packet.To, "reason", reason)
	}
}

type ipPortKey struct {
	ip    [16]byte // fixed-size to avoid string allocation
	ipLen uint8
	port  uint16
	isUDP bool
}

func (k *ipPortKey) FromNetAddr(addr net.Addr) error {
	switch addr := addr.(type) {
	case *net.UDPAddr:
		k.ipLen = uint8(copy(k.ip[:], addr.IP))
		k.port = uint16(addr.Port)
		k.isUDP = true
		return nil
	case *net.TCPAddr:
		k.ipLen = uint8(copy(k.ip[:], addr.IP))
		k.port = uint16(addr.Port)
		k.isUDP = false
		return nil
	default:
		ap, err := netip.ParseAddrPort(addr.String())
		if err != nil {
			return err
		}
		b := ap.Addr().As16()
		k.ip = b
		k.ipLen = 16
		k.port = ap.Port()
		k.isUDP = addr.Network() == "udp"
		return nil
	}
}

// addrMap is a concurrent address-to-V map keyed by ipPortKey.
//
// Get is on the hot path (called per packet delivery from every router
// shard) and uses RLock so all shards can read in parallel. Set and
// Delete take Lock — they're rare (per node add/remove), so writer
// exclusion is cheap.
type addrMap[V any] struct {
	mu    sync.RWMutex
	nodes map[ipPortKey]V
}

func (m *addrMap[V]) Get(addr net.Addr) (V, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var v V
	if len(m.nodes) == 0 {
		return v, false
	}
	var k ipPortKey
	if err := k.FromNetAddr(addr); err != nil {
		return v, false
	}
	v, ok := m.nodes[k]
	return v, ok
}

func (m *addrMap[V]) Set(addr net.Addr, v V) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.nodes == nil {
		m.nodes = make(map[ipPortKey]V)
	}

	var k ipPortKey
	if err := k.FromNetAddr(addr); err != nil {
		return err
	}
	m.nodes[k] = v
	return nil
}

func (m *addrMap[V]) Delete(addr net.Addr) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.nodes == nil {
		m.nodes = make(map[ipPortKey]V)
	}

	var k ipPortKey
	if err := k.FromNetAddr(addr); err != nil {
		return err
	}
	delete(m.nodes, k)
	return nil
}

// PerfectRouter is a router that has no latency or jitter and can route to
// every node
type PerfectRouter struct {
	OnDrop OnDrop
	nodes  addrMap[PacketReceiver]
}

func (r *PerfectRouter) RecvPacket(p *Packet) {
	conn, ok := r.nodes.Get(p.To)
	if !ok {
		if r.OnDrop != nil {
			r.OnDrop(p, DropReasonUnknownDestination)
		}
		return
	}

	conn.RecvPacket(p)
}

func (r *PerfectRouter) AddNode(addr net.Addr, conn PacketReceiver) {
	r.nodes.Set(addr, conn)
}

func (r *PerfectRouter) RemoveNode(addr net.Addr) {
	r.nodes.Delete(addr)
}

var _ Router = &PerfectRouter{}

// DefaultRouterBufferSize is the default capacity of each router shard's
// packet input channel. Larger buffers absorb burst traffic from many
// concurrent senders without backpressuring.
const DefaultRouterBufferSize = 8192

// DefaultRouterShardCount is the default number of dispatcher shards in
// the VariableLatencyRouter. Each shard runs an independent goroutine and
// owns a disjoint subset of destinations (keyed by dst-address hash), so
// the per-packet routing work parallelizes across shards.
const DefaultRouterShardCount = 16

type VariableLatencyRouter struct {
	PerfectRouter
	LatencyFunc func(packet *Packet) time.Duration
	CloseSignal chan struct{}

	// BufferSize sets each shard's input channel capacity. If zero,
	// DefaultRouterBufferSize is used.
	BufferSize int

	// ShardCount sets the number of dispatcher shards. If zero,
	// DefaultRouterShardCount is used. Packets to the same destination
	// always land on the same shard, so per-destination ordering is
	// preserved. Order across different destinations is not guaranteed
	// (it never was, since the single-goroutine version also delivered
	// by per-packet latency, not arrival order).
	ShardCount int

	shards []*routerShard
}

type routerShard struct {
	packets     chan *Packet
	packetCount int
	h           packetHeap
}

// ShardOccupancy returns the current occupancy of every shard's input
// channel. The slice has length ShardCount (or DefaultRouterShardCount if
// the field was zero at Start). Each value is in [0, BufferSize].
//
// Intended for monitoring: if any shard is consistently at capacity, the
// router is the bottleneck and senders are being backpressured.
func (r *VariableLatencyRouter) ShardOccupancy() []int {
	out := make([]int, len(r.shards))
	for i, s := range r.shards {
		out[i] = len(s.packets)
	}
	return out
}

// ShardCapacity returns the per-shard input channel capacity.
func (r *VariableLatencyRouter) ShardCapacity() int {
	if len(r.shards) == 0 {
		return 0
	}
	return cap(r.shards[0].packets)
}

func (r *VariableLatencyRouter) RecvPacket(p *Packet) {
	idx := r.shardIndex(p.To)
	select {
	case r.shards[idx].packets <- p:
	case <-r.CloseSignal:
	}
}

// fnvOffset32 and fnvPrime32 are the FNV-1a 32-bit constants. We inline
// the hash rather than depending on hash/fnv to avoid the interface
// overhead and allocation of constructing a Hash32 per call.
const (
	fnvOffset32 = 2166136261
	fnvPrime32  = 16777619
)

// shardIndex maps a destination address to a shard. Uses FNV-1a over the
// IP bytes plus the port, which avalanches well even when IPs share a
// prefix (e.g. simulation deployments using 10.0.X.Y). The simple
// multiplicative hash used previously concentrated load on a few shards
// when the high IP bytes were constant; FNV-1a spreads it uniformly.
//
// Packets with an unparseable destination land on shard 0; the
// PerfectRouter will then drop them as unknown-destination.
func (r *VariableLatencyRouter) shardIndex(addr net.Addr) int {
	if addr == nil {
		return 0
	}
	var k ipPortKey
	if err := k.FromNetAddr(addr); err != nil {
		return 0
	}
	h := uint32(fnvOffset32)
	for i := uint8(0); i < k.ipLen; i++ {
		h ^= uint32(k.ip[i])
		h *= fnvPrime32
	}
	// Mix in port too — useful when many simulated nodes share an IP
	// prefix and differ only in port.
	h ^= uint32(k.port & 0xff)
	h *= fnvPrime32
	h ^= uint32(k.port >> 8)
	h *= fnvPrime32
	return int(h) % len(r.shards)
}

// wgGo is the same as Go 1.25's wg.Go. Remove this when Go 1.26 is out
func wgGo(wg *sync.WaitGroup, f func()) {
	wg.Add(1)
	go func() {
		defer wg.Done()
		f()
	}()
}

func (r *VariableLatencyRouter) Start(wg *sync.WaitGroup) {
	bufSize := r.BufferSize
	if bufSize <= 0 {
		bufSize = DefaultRouterBufferSize
	}
	shardCount := r.ShardCount
	if shardCount <= 0 {
		shardCount = DefaultRouterShardCount
	}

	r.shards = make([]*routerShard, shardCount)
	for i := range r.shards {
		r.shards[i] = &routerShard{
			packets: make(chan *Packet, bufSize),
		}
	}

	for i := range r.shards {
		s := r.shards[i]
		wgGo(wg, func() { r.runShard(s) })
	}
}

func (r *VariableLatencyRouter) runShard(s *routerShard) {
	var nextDelivery time.Time
	deliveryTimer := time.NewTimer(0)
	deliveryTimer.Stop()

	for {
		select {
		case <-r.CloseSignal:
			return
		case p := <-s.packets:
			s.packetCount++
			latency := r.LatencyFunc(p)
			deliveryTime := time.Now().Add(latency)
			s.h.push(packetWithDeliveryTimeAndOrder{
				Packet:       p,
				order:        s.packetCount,
				deliveryTime: deliveryTime,
			})
			if nextDelivery.IsZero() || deliveryTime.Before(nextDelivery) {
				nextDelivery = deliveryTime
				deliveryTimer.Reset(latency)
			}
		case <-deliveryTimer.C:
			now := time.Now()
			for len(s.h) > 0 && !s.h[0].deliveryTime.After(now) {
				p := s.h.pop().Packet
				r.PerfectRouter.RecvPacket(p)
			}
			if len(s.h) > 0 {
				nextDelivery = s.h[0].deliveryTime
				deliveryTimer.Reset(nextDelivery.Sub(now))
			} else {
				nextDelivery = time.Time{}
			}
		}
	}
}

type simpleNodeFirewall struct {
	mu                sync.Mutex
	publiclyReachable bool
	packetsOutTo      map[string]struct{}
	node              PacketReceiver
}

func (f *simpleNodeFirewall) MarkPacketSentOut(p *Packet) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.packetsOutTo == nil {
		f.packetsOutTo = make(map[string]struct{})
	}
	f.packetsOutTo[p.To.String()] = struct{}{}
}

func (f *simpleNodeFirewall) IsPacketInAllowed(p *Packet) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.publiclyReachable {
		return true
	}

	_, ok := f.packetsOutTo[p.From.String()]
	return ok
}

func (f *simpleNodeFirewall) String() string {
	return fmt.Sprintf("public: %v, packetsOutTo: %v", f.publiclyReachable, f.packetsOutTo)
}

type SimpleFirewallRouter struct {
	OnDrop                 OnDrop
	mu                     sync.Mutex
	nodes                  map[string]*simpleNodeFirewall
	publiclyReachableAddrs map[string]bool
}

func (r *SimpleFirewallRouter) String() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	nodes := make([]string, 0, len(r.nodes))
	for _, node := range r.nodes {
		nodes = append(nodes, node.String())
	}
	return fmt.Sprintf("%v", nodes)
}

func (r *SimpleFirewallRouter) SetAddrPubliclyReachable(addr net.Addr) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.publiclyReachableAddrs == nil {
		r.publiclyReachableAddrs = make(map[string]bool)
	}
	r.publiclyReachableAddrs[addr.String()] = true
}

func (r *SimpleFirewallRouter) RecvPacket(p *Packet) {
	r.mu.Lock()
	defer r.mu.Unlock()
	toNode, exists := r.nodes[p.To.String()]
	if !exists {
		if r.OnDrop != nil {
			r.OnDrop(p, DropReasonUnknownDestination)
		}
		return
	}

	// Record that this node is sending a packet to the destination
	fromNode, exists := r.nodes[p.From.String()]
	if !exists {
		if r.OnDrop != nil {
			r.OnDrop(p, DropReasonUnknownSource)
		}
		return
	}
	fromNode.MarkPacketSentOut(p)

	if !toNode.IsPacketInAllowed(p) {
		if r.OnDrop != nil {
			r.OnDrop(p, DropReasonFirewalled)
		}
		return
	}

	toNode.node.RecvPacket(p)
}

func (r *SimpleFirewallRouter) AddNode(addr net.Addr, conn PacketReceiver) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.nodes == nil {
		r.nodes = make(map[string]*simpleNodeFirewall)
	}

	if publiclyReachable := r.publiclyReachableAddrs[addr.String()]; publiclyReachable {
		r.nodes[addr.String()] = &simpleNodeFirewall{
			publiclyReachable: true,
			node:              conn,
		}
		return
	}
	r.nodes[addr.String()] = &simpleNodeFirewall{
		packetsOutTo: make(map[string]struct{}),
		node:         conn,
	}
}

func (r *SimpleFirewallRouter) RemoveNode(addr net.Addr) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.nodes == nil {
		return
	}
	delete(r.nodes, addr.String())
}

var _ Router = &SimpleFirewallRouter{}
