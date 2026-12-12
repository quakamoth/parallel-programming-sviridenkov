use std::collections::VecDeque;
use std::sync::{Condvar, Mutex};

struct ChannelInner<T> {
    buffer: VecDeque<T>,
    closed: bool,
    waiting_senders: usize,
    waiting_receivers: usize,
    send_blocks: usize,
    rendezvous_active: bool,
    rendezvous_taken: bool,
    rendezvous_item: Option<T>,
}

/// Ограниченный многопоточный канал на мьютексе и двух условных переменных.
/// Поддерживает capacity == 0 (рандеву) и capacity >= 1.
pub struct BoundedChannel<T> {
    capacity: usize,
    inner: Mutex<ChannelInner<T>>,
    not_empty: Condvar,
    not_full: Condvar,
}

impl<T> BoundedChannel<T> {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            inner: Mutex::new(ChannelInner {
                buffer: VecDeque::with_capacity(capacity),
                closed: false,
                waiting_senders: 0,
                waiting_receivers: 0,
                send_blocks: 0,
                rendezvous_active: false,
                rendezvous_taken: false,
                rendezvous_item: None,
            }),
            not_empty: Condvar::new(),
            not_full: Condvar::new(),
        }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn send(&self, value: T) -> bool {
        let mut guard = self.inner.lock().unwrap();
        if self.capacity == 0 {
            while guard.rendezvous_active && !guard.closed {
                guard.waiting_senders += 1;
                guard = self.not_full.wait(guard).unwrap();
                guard.waiting_senders -= 1;
            }
            if guard.closed {
                return false;
            }
            guard.rendezvous_active = true;
            guard.rendezvous_taken = false;
            guard.rendezvous_item = Some(value);
            guard.send_blocks += 1;
            if guard.waiting_receivers > 0 {
                self.not_empty.notify_one();
            }
            while !guard.rendezvous_taken && !guard.closed {
                guard.waiting_senders += 1;
                guard = self.not_full.wait(guard).unwrap();
                guard.waiting_senders -= 1;
            }
            let delivered = guard.rendezvous_taken;
            guard.rendezvous_item = None;
            guard.rendezvous_active = false;
            guard.rendezvous_taken = false;
            if guard.waiting_senders > 0 {
                self.not_full.notify_one();
            }
            return delivered;
        }

        while guard.buffer.len() == self.capacity && !guard.closed {
            guard.send_blocks += 1;
            guard.waiting_senders += 1;
            guard = self.not_full.wait(guard).unwrap();
            guard.waiting_senders -= 1;
        }
        if guard.closed {
            return false;
        }
        guard.buffer.push_back(value);
        if guard.waiting_receivers > 0 {
            self.not_empty.notify_one();
        }
        true
    }

    pub fn try_send(&self, value: T) -> bool {
        let mut guard = self.inner.lock().unwrap();
        if guard.closed {
            return false;
        }
        if self.capacity == 0 {
            if guard.rendezvous_active || guard.waiting_receivers == 0 {
                return false;
            }
            guard.rendezvous_active = true;
            guard.rendezvous_taken = false;
            guard.rendezvous_item = Some(value);
            self.not_empty.notify_one();
            return true;
        }
        if guard.buffer.len() == self.capacity {
            return false;
        }
        guard.buffer.push_back(value);
        if guard.waiting_receivers > 0 {
            self.not_empty.notify_one();
        }
        true
    }

    pub fn receive(&self) -> Option<T> {
        let mut guard = self.inner.lock().unwrap();
        if self.capacity == 0 {
            while guard.rendezvous_item.is_none() && !guard.closed {
                guard.waiting_receivers += 1;
                guard = self.not_empty.wait(guard).unwrap();
                guard.waiting_receivers -= 1;
            }
            if let Some(val) = guard.rendezvous_item.take() {
                guard.rendezvous_taken = true;
                self.not_full.notify_all();
                return Some(val);
            }
            return None;
        }

        while guard.buffer.is_empty() && !guard.closed {
            guard.waiting_receivers += 1;
            guard = self.not_empty.wait(guard).unwrap();
            guard.waiting_receivers -= 1;
        }
        // Сначала проверяем наличие данных, и только потом признак закрытия.
        if let Some(val) = guard.buffer.pop_front() {
            if guard.waiting_senders > 0 {
                self.not_full.notify_one();
            }
            return Some(val);
        }
        None
    }

    pub fn try_receive(&self) -> Option<T> {
        let mut guard = self.inner.lock().unwrap();
        if self.capacity == 0 {
            if let Some(val) = guard.rendezvous_item.take() {
                guard.rendezvous_taken = true;
                self.not_full.notify_all();
                return Some(val);
            }
            return None;
        }
        let val = guard.buffer.pop_front();
        if val.is_some() && guard.waiting_senders > 0 {
            self.not_full.notify_one();
        }
        val
    }

    pub fn close(&self) {
        let mut guard = self.inner.lock().unwrap();
        guard.closed = true;
        self.not_empty.notify_all();
        self.not_full.notify_all();
    }

    pub fn send_blocks(&self) -> usize {
        self.inner.lock().unwrap().send_blocks
    }

    pub fn is_closed(&self) -> bool {
        self.inner.lock().unwrap().closed
    }

    pub fn len(&self) -> usize {
        self.inner.lock().unwrap().buffer.len()
    }
}
