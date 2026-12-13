use std::collections::VecDeque;
use std::sync::{Condvar, Mutex};

enum Rendezvous<T> {
    Idle,
    Offered { value: T, waiter: bool },
    Taken,
}

struct Inner<T> {
    buffer: VecDeque<T>,
    closed: bool,
    waiting_senders: usize,
    waiting_receivers: usize,
    send_blocks: usize,
    rv: Rendezvous<T>,
}

pub struct BoundedChannel<T> {
    capacity: usize,
    inner: Mutex<Inner<T>>,
    not_empty: Condvar,
    not_full: Condvar,
}

impl<T> BoundedChannel<T> {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            inner: Mutex::new(Inner {
                buffer: VecDeque::with_capacity(capacity),
                closed: false,
                waiting_senders: 0,
                waiting_receivers: 0,
                send_blocks: 0,
                rv: Rendezvous::Idle,
            }),
            not_empty: Condvar::new(),
            not_full: Condvar::new(),
        }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn send(&self, value: T) -> bool {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if self.capacity == 0 {
            while !matches!(g.rv, Rendezvous::Idle) && !g.closed {
                g.waiting_senders += 1;
                g = self.not_full.wait(g).unwrap_or_else(|e| e.into_inner());
                g.waiting_senders -= 1;
            }
            if g.closed {
                return false;
            }
            g.rv = Rendezvous::Offered {
                value,
                waiter: true,
            };
            g.send_blocks += 1;
            if g.waiting_receivers > 0 {
                self.not_empty.notify_one();
            }
            while matches!(g.rv, Rendezvous::Offered { .. }) && !g.closed {
                g.waiting_senders += 1;
                g = self.not_full.wait(g).unwrap_or_else(|e| e.into_inner());
                g.waiting_senders -= 1;
            }
            let delivered = matches!(
                std::mem::replace(&mut g.rv, Rendezvous::Idle),
                Rendezvous::Taken
            );
            if g.waiting_senders > 0 {
                self.not_full.notify_one();
            }
            return delivered;
        }

        while g.buffer.len() == self.capacity && !g.closed {
            g.send_blocks += 1;
            g.waiting_senders += 1;
            g = self.not_full.wait(g).unwrap_or_else(|e| e.into_inner());
            g.waiting_senders -= 1;
        }
        if g.closed {
            return false;
        }
        g.buffer.push_back(value);
        if g.waiting_receivers > 0 {
            self.not_empty.notify_one();
        }
        true
    }

    pub fn try_send(&self, value: T) -> bool {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if g.closed {
            return false;
        }
        if self.capacity == 0 {
            if !matches!(g.rv, Rendezvous::Idle) || g.waiting_receivers == 0 {
                return false;
            }
            g.rv = Rendezvous::Offered {
                value,
                waiter: false,
            };
            self.not_empty.notify_one();
            return true;
        }
        if g.buffer.len() == self.capacity {
            return false;
        }
        g.buffer.push_back(value);
        if g.waiting_receivers > 0 {
            self.not_empty.notify_one();
        }
        true
    }

    pub fn receive(&self) -> Option<T> {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if self.capacity == 0 {
            while !matches!(g.rv, Rendezvous::Offered { .. }) && !g.closed {
                g.waiting_receivers += 1;
                g = self.not_empty.wait(g).unwrap_or_else(|e| e.into_inner());
                g.waiting_receivers -= 1;
            }
            return self.pop_locked(&mut g);
        }

        while g.buffer.is_empty() && !g.closed {
            g.waiting_receivers += 1;
            g = self.not_empty.wait(g).unwrap_or_else(|e| e.into_inner());
            g.waiting_receivers -= 1;
        }
        // Дренируем остаток буфера до проверки closed.
        self.pop_locked(&mut g)
    }

    pub fn try_receive(&self) -> Option<T> {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        self.pop_locked(&mut g)
    }

    fn pop_locked(&self, g: &mut Inner<T>) -> Option<T> {
        if self.capacity == 0 {
            if !matches!(g.rv, Rendezvous::Offered { .. }) {
                return None;
            }
            let prev = std::mem::replace(&mut g.rv, Rendezvous::Idle);
            if let Rendezvous::Offered { value, waiter } = prev {
                if waiter {
                    g.rv = Rendezvous::Taken;
                    self.not_full.notify_all();
                } else if g.waiting_senders > 0 {
                    self.not_full.notify_one();
                }
                return Some(value);
            }
            return None;
        }
        let item = g.buffer.pop_front()?;
        if g.waiting_senders > 0 {
            self.not_full.notify_one();
        }
        Some(item)
    }

    pub fn close(&self) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.closed = true;
        self.not_empty.notify_all();
        self.not_full.notify_all();
    }

    pub fn send_blocks(&self) -> usize {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).send_blocks
    }

    pub fn is_closed(&self) -> bool {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).closed
    }
}
