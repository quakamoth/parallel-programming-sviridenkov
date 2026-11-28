use std::sync::Mutex;

use crate::Error;
use crate::queue::round_capacity;

struct State {
    head: usize,
    tail: usize,
    cells: Box<[u64]>,
}

pub struct BoundedMutexQueue {
    state: Mutex<State>,
}

impl BoundedMutexQueue {
    pub fn new(requested: usize) -> Result<Self, Error> {
        let capacity = round_capacity(requested)?;
        Ok(Self {
            state: Mutex::new(State {
                head: 0,
                tail: 0,
                cells: vec![0; capacity].into_boxed_slice(),
            }),
        })
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.state
            .lock()
            .expect("мьютекс baseline отравлен")
            .cells
            .len()
    }

    pub fn try_push(&self, value: u64) -> bool {
        let mut state = self.state.lock().expect("мьютекс baseline отравлен");
        let capacity = state.cells.len();
        if state.tail.wrapping_sub(state.head) == capacity {
            return false;
        }
        let index = state.tail & (capacity - 1);
        state.cells[index] = value;
        state.tail = state.tail.wrapping_add(1);
        true
    }

    pub fn try_pop(&self, value: &mut u64) -> bool {
        let mut state = self.state.lock().expect("мьютекс baseline отравлен");
        if state.head == state.tail {
            return false;
        }
        *value = state.cells[state.head & (state.cells.len() - 1)];
        state.head = state.head.wrapping_add(1);
        true
    }
}
