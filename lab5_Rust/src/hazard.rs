use std::cell::UnsafeCell;
use std::collections::{HashSet, VecDeque};
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

pub struct Node {
    pub next: AtomicPtr<Node>,
    pub value: AtomicU64,
}

impl Node {
    fn into_raw(value: u64) -> *mut Node {
        Box::into_raw(Box::new(Node {
            next: AtomicPtr::new(ptr::null_mut()),
            value: AtomicU64::new(value),
        }))
    }
}

struct PoolFree {
    queue: VecDeque<*mut Node>,
    set: HashSet<*mut Node>,
}

impl PoolFree {
    fn clear(&mut self) {
        self.set.clear();
        for node in self.queue.drain(..) {
            // SAFETY: все узлы в free принадлежат пулу и не находятся в активных руках потоков.
            unsafe { drop(Box::from_raw(node)) };
        }
    }
}

pub struct NodePool {
    free: Mutex<PoolFree>,
    allocated: AtomicU64,
    freed: AtomicU64,
}

// SAFETY: список свободных узлов защищён `Mutex`, счётчики атомарны.
unsafe impl Send for NodePool {}
// SAFETY: все мутации списка свободных узлов синхронизированы через `self.free`.
unsafe impl Sync for NodePool {}

impl NodePool {
    pub fn new() -> Self {
        Self {
            free: Mutex::new(PoolFree {
                queue: VecDeque::new(),
                set: HashSet::new(),
            }),
            allocated: AtomicU64::new(0),
            freed: AtomicU64::new(0),
        }
    }

    pub fn allocate(&self, value: u64) -> *mut Node {
        let recycled = {
            let mut free = self.free.lock().expect("список свободных отравлен");
            let popped = free.queue.pop_front();
            if let Some(node) = popped {
                free.set.remove(&node);
            }
            popped
        };

        match recycled {
            Some(node) => {
                // SAFETY: узел взят из `free`; его поля атомарны, а в guarded-режиме он недоступен другим потокам
                // (в naive-режиме переиспользование намеренно демонстрирует ABA без UB на чтении/записи `value`).
                unsafe {
                    (*node).value.store(value, Ordering::Relaxed);
                    (*node).next.store(ptr::null_mut(), Ordering::Relaxed);
                }
                node
            }
            None => {
                self.allocated.fetch_add(1, Ordering::Relaxed);
                Node::into_raw(value)
            }
        }
    }

    /// # Safety
    /// `node` должен быть выделен этим пулом, извлечён из стека и недоступен другим потокам.
    pub unsafe fn release(&self, node: *mut Node) {
        if node.is_null() {
            return;
        }
        let mut free = self.free.lock().expect("список свободных отравлен");
        if free.set.insert(node) {
            free.queue.push_back(node);
            self.freed.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn allocated(&self) -> u64 {
        self.allocated.load(Ordering::Relaxed)
    }

    pub fn freed(&self) -> u64 {
        self.freed.load(Ordering::Relaxed)
    }

    pub fn free_len(&self) -> usize {
        self.free.lock().map(|free| free.queue.len()).unwrap_or(0)
    }

    pub fn clear_free(&self) {
        self.free.lock().expect("список свободных отравлен").clear();
    }
}

impl Default for NodePool {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for NodePool {
    fn drop(&mut self) {
        self.free.get_mut().expect("список свободных отравлен").clear();
    }
}

pub const MAX_THREADS: usize = 256;
const SCAN_THRESHOLD: usize = 2 * MAX_THREADS;

pub type SharedPool = Arc<NodePool>;
pub type SharedRegistry = Arc<Registry>;

#[repr(align(64))]
struct Slot {
    hazard: AtomicPtr<Node>,
    used: AtomicBool,
    deferred: UnsafeCell<Vec<*mut Node>>,
}

impl Slot {
    fn new() -> Self {
        Self {
            hazard: AtomicPtr::new(ptr::null_mut()),
            used: AtomicBool::new(false),
            deferred: UnsafeCell::new(Vec::new()),
        }
    }
}

pub struct Registry {
    slots: Vec<Slot>,
    pending: AtomicUsize,
    pool: SharedPool,
}

// SAFETY: каждый слот захватывается эксклюзивно через CAS на `used`, а `hazard` атомарен.
unsafe impl Send for Registry {}
// SAFETY: к `Slot::deferred` обращается только владелец слота (или `&mut self` при `Drop`).
unsafe impl Sync for Registry {}

impl Registry {
    pub fn new(pool: SharedPool) -> Self {
        Self {
            slots: (0..MAX_THREADS).map(|_| Slot::new()).collect(),
            pending: AtomicUsize::new(0),
            pool,
        }
    }

    fn acquire_slot(&self) -> Option<usize> {
        for (index, slot) in self.slots.iter().enumerate() {
            if slot
                .used
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                slot.hazard.store(ptr::null_mut(), Ordering::Relaxed);
                return Some(index);
            }
        }
        None
    }

    fn release_slot(&self, slot: usize) {
        self.slots[slot].hazard.store(ptr::null_mut(), Ordering::Release);
        self.slots[slot].used.store(false, Ordering::Release);
    }

    pub fn guard(&self) -> Option<Guard<'_>> {
        self.acquire_slot().map(|slot| Guard {
            registry: self,
            slot,
        })
    }

    fn protected_set(&self) -> Vec<*mut Node> {
        let mut protected: Vec<*mut Node> = self
            .slots
            .iter()
            .map(|slot| slot.hazard.load(Ordering::SeqCst))
            .filter(|node| !node.is_null())
            .collect();
        protected.sort_unstable();
        protected
    }

    /// # Safety
    /// Вызывающий поток должен владеть `Guard` со слотом `slot`, а `node` уже снят со стека.
    pub unsafe fn retire(&self, slot: usize, node: *mut Node) {
        debug_assert!(slot < MAX_THREADS);
        // SAFETY: вызывающий владеет `Guard` для `slot`, поэтому доступ к `deferred` эксклюзивен.
        let deferred = unsafe { &mut *self.slots[slot].deferred.get() };
        deferred.push(node);
        self.pending.fetch_add(1, Ordering::Relaxed);
        if deferred.len() < SCAN_THRESHOLD {
            return;
        }

        let batch = std::mem::take(deferred);
        let protected = self.protected_set();
        let mut released = 0usize;
        for candidate in batch {
            if protected.binary_search(&candidate).is_ok() {
                deferred.push(candidate);
            } else {
                // SAFETY: `candidate` уже извлечён из стека и отсутствует среди активных hazard-указателей.
                unsafe { self.pool.release(candidate) };
                released += 1;
            }
        }
        if released > 0 {
            self.pending.fetch_sub(released, Ordering::Relaxed);
        }
    }

    pub fn pending_len(&self) -> usize {
        self.pending.load(Ordering::Relaxed)
    }
}

impl Drop for Registry {
    fn drop(&mut self) {
        for slot in &mut self.slots {
            for node in slot.deferred.get_mut().drain(..) {
                // SAFETY: при `Drop` реестра активных `Guard` уже нет, все отложенные узлы безопасно вернуть в пул.
                unsafe { self.pool.release(node) };
            }
        }
        *self.pending.get_mut() = 0;
    }
}

pub struct Guard<'a> {
    registry: &'a Registry,
    slot: usize,
}

impl<'a> Guard<'a> {
    pub fn slot(&self) -> usize {
        self.slot
    }

    pub fn protect(&self, node: *mut Node) {
        self.registry.slots[self.slot]
            .hazard
            .store(node, Ordering::SeqCst);
    }

    pub fn clear(&self) {
        self.registry.slots[self.slot]
            .hazard
            .store(ptr::null_mut(), Ordering::SeqCst);
    }
}

impl Drop for Guard<'_> {
    fn drop(&mut self) {
        self.registry.release_slot(self.slot);
    }
}
