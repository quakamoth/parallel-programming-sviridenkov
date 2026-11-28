package solution

import (
	"sync"
	"sync/atomic"
)

type Node struct {
	next  atomic.Pointer[Node]
	value atomic.Uint64
}

func (n *Node) Value() uint64 { return n.value.Load() }

func (n *Node) set(value uint64, next *Node) {
	n.value.Store(value)
	n.next.Store(next)
}

func (n *Node) clear() {
	n.next.Store(nil)
	n.value.Store(0)
}

const guardedArenaChunkSize = 256

type nodeArenaChunk struct {
	nodes [guardedArenaChunkSize]Node
	next  atomic.Uint32
}

type nodeArena struct {
	current   atomic.Pointer[nodeArenaChunk]
	refillMu  sync.Mutex
	allocated atomic.Uint64
}

func newNodeArena() *nodeArena { return &nodeArena{} }

func (a *nodeArena) allocate(value uint64) *Node {
	for {
		chunk := a.current.Load()
		if chunk == nil {
			a.refill(nil)
			continue
		}

		index := chunk.next.Add(1) - 1
		if index < guardedArenaChunkSize {
			node := &chunk.nodes[index]
			node.value.Store(value)
			return node
		}
		a.refill(chunk)
	}
}

func (a *nodeArena) refill(old *nodeArenaChunk) {
	a.refillMu.Lock()
	defer a.refillMu.Unlock()
	if a.current.Load() != old {
		return
	}

	a.allocated.Add(1)
	a.current.Store(new(nodeArenaChunk))
}

func (a *nodeArena) allocatedCount() uint64 { return a.allocated.Load() }

type NodePool struct {
	mu        sync.Mutex
	free      []*Node
	head      int
	allocated atomic.Uint64
	recycled  atomic.Uint64
	freed     atomic.Uint64
}

func NewNodePool() *NodePool { return &NodePool{} }

func (p *NodePool) Allocate(value uint64) *Node {
	p.mu.Lock()
	var reused *Node
	if p.head < len(p.free) {
		reused = p.free[p.head]
		p.free[p.head] = nil
		p.head++
		if p.head == len(p.free) {
			p.free = p.free[:0]
			p.head = 0
		} else if p.head >= 64 && p.head*2 >= len(p.free) {
			n := copy(p.free, p.free[p.head:])
			clear(p.free[n:])
			p.free = p.free[:n]
			p.head = 0
		}
	}
	p.mu.Unlock()

	if reused != nil {
		reused.set(value, nil)
		p.recycled.Add(1)
		return reused
	}

	p.allocated.Add(1)
	fresh := &Node{}
	fresh.value.Store(value)
	return fresh
}

func (p *NodePool) Release(node *Node) {
	if node == nil {
		return
	}
	p.mu.Lock()
	p.free = append(p.free, node)
	p.mu.Unlock()
	p.freed.Add(1)
}

func (p *NodePool) Allocated() uint64 { return p.allocated.Load() }

func (p *NodePool) Recycled() uint64 { return p.recycled.Load() }

func (p *NodePool) Freed() uint64 { return p.freed.Load() }

func (p *NodePool) FreeLen() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.free) - p.head
}

func (p *NodePool) ClearFree() {
	p.mu.Lock()
	clear(p.free)
	p.free = nil
	p.head = 0
	p.mu.Unlock()
}
