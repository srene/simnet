package simnet

import (
	"sync"
	"time"
)

const Mibps = 1_000_000

const DefaultFlowBucketCount = 128

// DefaultLinkBufferSize is the default capacity of the linkDriver's input
// channel. Larger buffers absorb burst traffic when many packets arrive at
// the same node within a short window.
const DefaultLinkBufferSize = 1024

// LinkSettings defines the network characteristics for a simulated link direction
type LinkSettings struct {
	// BitsPerSecond specifies the bandwidth limit in bits per second
	BitsPerSecond int

	// MTU (Maximum Transmission Unit) specifies the maximum packet size in bytes
	MTU int

	// FlowBucketCount sets the number of flow buckets for FQ-CoDel. If zero
	// defaults to DefaultFlowBucketCount
	FlowBucketCount int

	// BufferSize sets the linkDriver's input channel capacity. If zero,
	// DefaultLinkBufferSize is used.
	BufferSize int

	// NoAQM disables fq_codel and rate limiting on this link direction.
	// Packets are forwarded straight from the input channel to the receiver
	// with no queueing or shaping. Use this when the simulation does not
	// model congestion (e.g. when validating protocol behavior at scale
	// where AQM artifacts are noise). BitsPerSecond, MTU, and
	// FlowBucketCount are ignored in this mode.
	NoAQM bool
}

// Simlink simulates a bidirectional network link with variable latency,
// bandwidth limiting, and CoDel-based bufferbloat mitigation
type Simlink struct {
	up   *linkDriver
	down *linkDriver
}

func NewSimlink(
	closeSignal chan struct{},
	linkSettings NodeBiDiLinkSettings,
	upPacketReceiver PacketReceiver,
	downPacketReceiver PacketReceiver,
) *Simlink {
	const (
		target     = 5 * time.Millisecond
		interval   = 100 * time.Millisecond
		defaultMTU = 1500
	)

	if linkSettings.Uplink.MTU == 0 {
		linkSettings.Uplink.MTU = defaultMTU
	}
	if linkSettings.Downlink.MTU == 0 {
		linkSettings.Downlink.MTU = defaultMTU
	}

	if linkSettings.Uplink.FlowBucketCount == 0 {
		linkSettings.Uplink.FlowBucketCount = DefaultFlowBucketCount
	}
	if linkSettings.Downlink.FlowBucketCount == 0 {
		linkSettings.Downlink.FlowBucketCount = DefaultFlowBucketCount
	}

	if linkSettings.Uplink.BufferSize <= 0 {
		linkSettings.Uplink.BufferSize = DefaultLinkBufferSize
	}
	if linkSettings.Downlink.BufferSize <= 0 {
		linkSettings.Downlink.BufferSize = DefaultLinkBufferSize
	}

	return &Simlink{
		up: newLinkDriver(
			target, interval,
			linkSettings.Uplink.MTU,
			linkSettings.Uplink.FlowBucketCount,
			linkSettings.Uplink.MTU, linkSettings.Uplink.BitsPerSecond,
			linkSettings.Uplink.BufferSize,
			linkSettings.Uplink.NoAQM,
			upPacketReceiver,
			closeSignal,
		),
		down: newLinkDriver(
			target, interval,
			linkSettings.Downlink.MTU,
			linkSettings.Downlink.FlowBucketCount,
			linkSettings.Downlink.MTU, linkSettings.Downlink.BitsPerSecond,
			linkSettings.Downlink.BufferSize,
			linkSettings.Downlink.NoAQM,
			downPacketReceiver,
			closeSignal,
		),
	}
}

func (l *Simlink) Start(wg *sync.WaitGroup) {
	l.up.Start(wg)
	l.down.Start(wg)
}

// UpOccupancy returns the current occupancy of the uplink driver's input
// channel.
func (l *Simlink) UpOccupancy() int { return len(l.up.newPacket) }

// DownOccupancy returns the current occupancy of the downlink driver's
// input channel.
func (l *Simlink) DownOccupancy() int { return len(l.down.newPacket) }

// LinkCapacity returns the per-direction linkDriver buffer capacity.
// Both up and down are sized the same when created via NewSimlink with
// the same LinkSettings, but technically they could differ; this returns
// the up direction's capacity.
func (l *Simlink) LinkCapacity() int { return cap(l.up.newPacket) }

type linkDriver struct {
	newPacket     chan *Packet
	q             fqCoDel
	rateLink      *RateLink
	closeSignal   chan struct{}
	pendingPacket *Packet

	// noAQM is set when fq_codel and rate limiting are disabled. In that
	// mode, the driver's Start loop forwards packets straight from
	// newPacket to receiver — no queueing, no shaping. See
	// LinkSettings.NoAQM.
	noAQM    bool
	receiver PacketReceiver
}

func newLinkDriver(
	target, interval time.Duration,
	quantum int,
	flowCount int,
	mtu int, bandwidth int,
	bufferSize int,
	noAQM bool,
	receiver PacketReceiver,
	closeSignal chan struct{}) *linkDriver {
	if bufferSize <= 0 {
		bufferSize = DefaultLinkBufferSize
	}
	d := &linkDriver{
		newPacket:   make(chan *Packet, bufferSize),
		closeSignal: closeSignal,
		noAQM:       noAQM,
		receiver:    receiver,
	}
	if !noAQM {
		d.q = newFqCoDel(target, interval, quantum, flowCount)
		d.rateLink = NewRateLink(bandwidth, mtu, receiver)
	}
	return d
}

func (d *linkDriver) RecvPacket(p *Packet) {
	select {
	case d.newPacket <- p:
	case <-d.closeSignal:
	}
}

// processQueue sends the pending packet and dequeues more.
// Returns the delay before next send, or 0 if nothing pending.
func (d *linkDriver) processQueue() time.Duration {
	for {
		if d.pendingPacket != nil {
			d.rateLink.RecvPacket(d.pendingPacket)
			d.pendingPacket = nil
		}

		p, ok := d.q.Dequeue()
		if !ok {
			return 0 // queue empty
		}
		d.pendingPacket = p
		now := time.Now()
		if d.rateLink.AllowN(now, len(p.buf)) {
			continue // can send immediately
		}
		return d.rateLink.Reserve(now, len(p.buf))
	}
}

func (d *linkDriver) Start(wg *sync.WaitGroup) {
	if d.noAQM {
		// Fast path: skip fq_codel + rate limiting entirely. Packets go
		// straight from the input channel to the receiver, with only the
		// channel itself acting as a buffer. This avoids the per-packet
		// hash/flow-bucket/AllowN cost (~5-10× per-packet speedup vs the
		// AQM path) and is appropriate when the simulation does not need
		// congestion modeling.
		wgGo(wg, func() {
			for {
				select {
				case <-d.closeSignal:
					return
				case packet := <-d.newPacket:
					d.receiver.RecvPacket(packet)
				}
			}
		})
		return
	}
	wgGo(wg, func() {
		deqTimer := time.NewTimer(0)
		deqTimer.Stop()

		for {
			select {
			case <-d.closeSignal:
				return
			case packet := <-d.newPacket:
				d.q.Enqueue(packet)
				if d.pendingPacket == nil {
					if delay := d.processQueue(); delay > 0 {
						deqTimer.Reset(delay)
					}
				}
			case <-deqTimer.C:
				if delay := d.processQueue(); delay > 0 {
					deqTimer.Reset(delay)
				}
			}
		}
	})
}
