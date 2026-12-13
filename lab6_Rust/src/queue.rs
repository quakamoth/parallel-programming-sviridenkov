use std::cell::UnsafeCell;
use std::error::Error as StdError;
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};

const SINGLE_EMPTY: usize = 0;
const SINGLE_FULL: usize = 1;
const SINGLE_WRITING: usize = 2;
const SINGLE_READING: usize = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CapacityError {
    Zero,
    Overflow,
}

impl fmt::Display for CapacityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Zero => f.write_str("ёмкость должна быть больше нуля"),
            Self::Overflow => f.write_str("слишком большая ёмкость очереди"),
        }
    }
}

impl StdError for CapacityError {}

pub fn round_capacity(requested: usize) -> Result<usize, CapacityError> {
    if requested == 0 {
        return Err(CapacityError::Zero);
    }
    requested
        .checked_next_power_of_two()
        .ok_or(CapacityError::Overflow)
}

#[inline]
fn sequence_difference(sequence: usize, position: usize) -> isize {
    sequence.wrapping_sub(position) as isize
}

#[repr(align(64))]
struct CacheLine<T>(T);

#[repr(align(64))]
struct Cell {
    sequence: AtomicUsize,
    value: UnsafeCell<u64>,
}

impl Cell {
    fn new(index: usize) -> Self {
        Self {
            sequence: AtomicUsize::new(index),
            value: UnsafeCell::new(0),
        }
    }
}

#[repr(align(64))]
pub struct BoundedMpmcQueue {
    mask: usize,
    enqueue: CacheLine<AtomicUsize>,
    dequeue: CacheLine<AtomicUsize>,
    cells: Box<[Cell]>,
}

// SAFETY: очередь хранит `u64` (Copy + Send), а доступ к `Cell::value`
// строго упорядочен протоколом `sequence` (Acquire/Release) и CAS на `enqueue`/`dequeue`.
unsafe impl Send for BoundedMpmcQueue {}
// SAFETY: протокол Выюкова гарантирует, что в каждый момент к конкретному `Cell::value`
// обращается ровно один поток (либо производитель после CAS `enqueue`, либо потребитель после CAS `dequeue`).
unsafe impl Sync for BoundedMpmcQueue {}

impl BoundedMpmcQueue {
    pub fn new(requested: usize) -> Result<Self, CapacityError> {
        let capacity = round_capacity(requested)?;
        Ok(Self {
            mask: capacity - 1,
            enqueue: CacheLine(AtomicUsize::new(0)),
            dequeue: CacheLine(AtomicUsize::new(0)),
            cells: (0..capacity).map(Cell::new).collect(),
        })
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.mask + 1
    }

    pub fn try_push(&self, value: u64) -> bool {
        if self.mask == 0 {
            return self.try_push_single(value);
        }

        let mut position = self.enqueue.0.load(Ordering::Relaxed);
        loop {
            let cell = &self.cells[position & self.mask];
            let sequence = cell.sequence.load(Ordering::Acquire);
            match sequence_difference(sequence, position) {
                0 => {
                    if self
                        .enqueue
                        .0
                        .compare_exchange_weak(
                            position,
                            position.wrapping_add(1),
                            Ordering::Relaxed,
                            Ordering::Relaxed,
                        )
                        .is_ok()
                    {
                        // SAFETY: CAS на `enqueue` закрепил позицию `position` эксклюзивно за этим потоком,
                        // а Acquire-чтение `sequence == position` синхронизировалось с завершением предыдущего чтения.
                        unsafe {
                            *cell.value.get() = value;
                        }
                        cell.sequence
                            .store(position.wrapping_add(1), Ordering::Release);
                        return true;
                    }
                    position = self.enqueue.0.load(Ordering::Relaxed);
                }
                difference if difference < 0 => return false,
                _ => position = self.enqueue.0.load(Ordering::Relaxed),
            }
        }
    }

    pub fn try_pop(&self, value: &mut u64) -> bool {
        if self.mask == 0 {
            return self.try_pop_single(value);
        }

        let mut position = self.dequeue.0.load(Ordering::Relaxed);
        loop {
            let cell = &self.cells[position & self.mask];
            let sequence = cell.sequence.load(Ordering::Acquire);
            match sequence_difference(sequence, position.wrapping_add(1)) {
                0 => {
                    if self
                        .dequeue
                        .0
                        .compare_exchange_weak(
                            position,
                            position.wrapping_add(1),
                            Ordering::Relaxed,
                            Ordering::Relaxed,
                        )
                        .is_ok()
                    {
                        // SAFETY: CAS на `dequeue` закрепил позицию `position` за этим потоком,
                        // а Acquire-чтение `sequence == position + 1` гарантирует видимость записи производителя.
                        unsafe {
                            *value = *cell.value.get();
                        }
                        cell.sequence.store(
                            position.wrapping_add(self.mask).wrapping_add(1),
                            Ordering::Release,
                        );
                        return true;
                    }
                    position = self.dequeue.0.load(Ordering::Relaxed);
                }
                difference if difference < 0 => return false,
                _ => position = self.dequeue.0.load(Ordering::Relaxed),
            }
        }
    }

    fn try_push_single(&self, value: u64) -> bool {
        let cell = &self.cells[0];
        loop {
            match cell.sequence.compare_exchange_weak(
                SINGLE_EMPTY,
                SINGLE_WRITING,
                Ordering::Acquire,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    // SAFETY: CAS `SINGLE_EMPTY -> SINGLE_WRITING` дал эксклюзивное владение единственной ячейкой.
                    unsafe {
                        *cell.value.get() = value;
                    }
                    cell.sequence.store(SINGLE_FULL, Ordering::Release);
                    return true;
                }
                Err(SINGLE_EMPTY) => {}
                Err(_) => return false,
            }
        }
    }

    fn try_pop_single(&self, value: &mut u64) -> bool {
        let cell = &self.cells[0];
        loop {
            match cell.sequence.compare_exchange_weak(
                SINGLE_FULL,
                SINGLE_READING,
                Ordering::Acquire,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    // SAFETY: CAS `SINGLE_FULL -> SINGLE_READING` дал эксклюзивное владение единственной ячейкой.
                    unsafe {
                        *value = *cell.value.get();
                    }
                    cell.sequence.store(SINGLE_EMPTY, Ordering::Release);
                    return true;
                }
                Err(SINGLE_FULL) => {}
                Err(_) => return false,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::mem;

    const CACHE_LINE: usize = 64;

    use super::*;

    #[test]
    fn capacity_rounding_rejects_zero_and_overflow() {
        for (requested, expected) in [(1, 1), (2, 2), (3, 4), (5, 8), (129, 256)] {
            assert_eq!(round_capacity(requested), Ok(expected));
        }
        assert_eq!(round_capacity(0), Err(CapacityError::Zero));
        assert_eq!(round_capacity(usize::MAX), Err(CapacityError::Overflow));
    }

    #[test]
    fn sequence_difference_is_signed_across_wraparound() {
        assert_eq!(sequence_difference(usize::MAX, 0), -1);
        assert_eq!(sequence_difference(0, usize::MAX), 1);
        assert_eq!(sequence_difference(7, 5), 2);
        assert_eq!(sequence_difference(5, 7), -2);
    }

    #[test]
    fn positions_and_cells_do_not_share_cache_lines() {
        let queue = BoundedMpmcQueue::new(8).unwrap();
        let enqueue = (&queue.enqueue.0 as *const AtomicUsize) as usize;
        let dequeue = (&queue.dequeue.0 as *const AtomicUsize) as usize;
        let first_cell = queue.cells.as_ptr() as usize;

        assert_eq!(mem::align_of::<BoundedMpmcQueue>(), CACHE_LINE);
        assert_eq!(mem::size_of::<Cell>() % CACHE_LINE, 0);
        assert_eq!(enqueue % CACHE_LINE, 0);
        assert_eq!(dequeue % CACHE_LINE, 0);
        assert_eq!(first_cell % CACHE_LINE, 0);
        assert!(dequeue.abs_diff(enqueue) >= CACHE_LINE);
    }

    #[test]
    fn ring_works_when_positions_wrap_around() {
        let queue = BoundedMpmcQueue::new(2).unwrap();
        let position = usize::MAX - 1;
        queue.enqueue.0.store(position, Ordering::Relaxed);
        queue.dequeue.0.store(position, Ordering::Relaxed);
        queue.cells[0]
            .sequence
            .store(position, Ordering::Relaxed);
        queue.cells[1]
            .sequence
            .store(position.wrapping_add(1), Ordering::Relaxed);

        assert!(queue.try_push(10));
        assert!(queue.try_push(20));
        assert!(!queue.try_push(30));
        assert_eq!(queue.enqueue.0.load(Ordering::Relaxed), 0);

        let mut value = 0;
        assert!(queue.try_pop(&mut value));
        assert_eq!(value, 10);
        assert!(queue.try_pop(&mut value));
        assert_eq!(value, 20);
        assert!(!queue.try_pop(&mut value));
        assert_eq!(queue.dequeue.0.load(Ordering::Relaxed), 0);

        assert!(queue.try_push(40));
        assert!(queue.try_pop(&mut value));
        assert_eq!(value, 40);
    }
}
