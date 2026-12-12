package solution

import "sync"

// BoundedChannel — ограниченный канал на мьютексе, двух условных переменных и кольцевом буфере.
// Поддерживает capacity == 0 (синхронное рандеву) и capacity >= 1.
type BoundedChannel[T any] struct {
	capacity         int
	mu               sync.Mutex
	notEmpty         *sync.Cond
	notFull          *sync.Cond
	buffer           []T
	head             int
	tail             int
	size             int
	waitingSenders   int
	waitingReceivers int
	sendBlocks       int
	closed           bool

	rendezvousActive bool
	rendezvousTaken  bool
	rendezvousHas    bool
	rendezvousItem   T
}

func NewBoundedChannel[T any](capacity int) *BoundedChannel[T] {
	if capacity < 0 {
		capacity = 0
	}
	ch := &BoundedChannel[T]{
		capacity: capacity,
	}
	if capacity > 0 {
		ch.buffer = make([]T, capacity)
	}
	ch.notEmpty = sync.NewCond(&ch.mu)
	ch.notFull = sync.NewCond(&ch.mu)
	return ch
}

func (c *BoundedChannel[T]) Capacity() int {
	return c.capacity
}

func (c *BoundedChannel[T]) Send(value T) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.capacity == 0 {
		for c.rendezvousActive && !c.closed {
			c.waitingSenders++
			c.notFull.Wait()
			c.waitingSenders--
		}
		if c.closed {
			return false
		}
		c.rendezvousActive = true
		c.rendezvousTaken = false
		c.rendezvousHas = true
		c.rendezvousItem = value
		c.sendBlocks++
		if c.waitingReceivers > 0 {
			c.notEmpty.Signal()
		}
		for !c.rendezvousTaken && !c.closed {
			c.waitingSenders++
			c.notFull.Wait()
			c.waitingSenders--
		}
		delivered := c.rendezvousTaken
		var zero T
		c.rendezvousItem = zero
		c.rendezvousHas = false
		c.rendezvousActive = false
		c.rendezvousTaken = false
		if c.waitingSenders > 0 {
			c.notFull.Signal()
		}
		return delivered
	}

	for c.size == c.capacity && !c.closed {
		c.sendBlocks++
		c.waitingSenders++
		c.notFull.Wait()
		c.waitingSenders--
	}
	if c.closed {
		return false
	}
	c.buffer[c.tail] = value
	c.tail = (c.tail + 1) % c.capacity
	c.size++
	if c.waitingReceivers > 0 {
		c.notEmpty.Signal()
	}
	return true
}

func (c *BoundedChannel[T]) TrySend(value T) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return false
	}
	if c.capacity == 0 {
		if c.rendezvousActive || c.waitingReceivers == 0 {
			return false
		}
		c.rendezvousActive = true
		c.rendezvousTaken = false
		c.rendezvousHas = true
		c.rendezvousItem = value
		c.notEmpty.Signal()
		return true
	}
	if c.size == c.capacity {
		return false
	}
	c.buffer[c.tail] = value
	c.tail = (c.tail + 1) % c.capacity
	c.size++
	if c.waitingReceivers > 0 {
		c.notEmpty.Signal()
	}
	return true
}

func (c *BoundedChannel[T]) Receive() (T, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	var zero T
	if c.capacity == 0 {
		for !c.rendezvousHas && !c.closed {
			c.waitingReceivers++
			c.notEmpty.Wait()
			c.waitingReceivers--
		}
		if c.rendezvousHas {
			val := c.rendezvousItem
			c.rendezvousItem = zero
			c.rendezvousHas = false
			c.rendezvousTaken = true
			c.notFull.Broadcast()
			return val, true
		}
		return zero, false
	}

	for c.size == 0 && !c.closed {
		c.waitingReceivers++
		c.notEmpty.Wait()
		c.waitingReceivers--
	}
	// Сначала проверяем наличие данных, затем признак закрытия.
	if c.size > 0 {
		val := c.buffer[c.head]
		c.buffer[c.head] = zero
		c.head = (c.head + 1) % c.capacity
		c.size--
		if c.waitingSenders > 0 {
			c.notFull.Signal()
		}
		return val, true
	}
	return zero, false
}

func (c *BoundedChannel[T]) TryReceive() (T, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	var zero T
	if c.capacity == 0 {
		if !c.rendezvousHas {
			return zero, false
		}
		val := c.rendezvousItem
		c.rendezvousItem = zero
		c.rendezvousHas = false
		c.rendezvousTaken = true
		c.notFull.Broadcast()
		return val, true
	}
	if c.size == 0 {
		return zero, false
	}
	val := c.buffer[c.head]
	c.buffer[c.head] = zero
	c.head = (c.head + 1) % c.capacity
	c.size--
	if c.waitingSenders > 0 {
		c.notFull.Signal()
	}
	return val, true
}

func (c *BoundedChannel[T]) Close() {
	c.mu.Lock()
	c.closed = true
	c.notEmpty.Broadcast()
	c.notFull.Broadcast()
	c.mu.Unlock()
}

func (c *BoundedChannel[T]) SendBlocks() int {
	c.mu.Lock()
	n := c.sendBlocks
	c.mu.Unlock()
	return n
}

func (c *BoundedChannel[T]) IsClosed() bool {
	c.mu.Lock()
	cl := c.closed
	c.mu.Unlock()
	return cl
}
