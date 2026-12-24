use std::ptr;
use std::sync::atomic::{AtomicPtr, Ordering};

use crate::hazard::{Node, SharedPool, SharedRegistry};

pub struct TreiberStack {
    head: AtomicPtr<Node>,
    pool: SharedPool,
    registry: SharedRegistry,
}

impl TreiberStack {
    pub fn new(pool: SharedPool, registry: SharedRegistry) -> Self {
        Self {
            head: AtomicPtr::new(ptr::null_mut()),
            pool,
            registry,
        }
    }

    pub fn pool(&self) -> &SharedPool {
        &self.pool
    }

    pub fn push(&self, value: u64) {
        let node = self.pool.allocate(value);

        let mut head = self.head.load(Ordering::Acquire);
        loop {
            // SAFETY: `node` только что выделен пулом и ещё не опубликован в стеке.
            unsafe { (*node).next.store(head, Ordering::Relaxed) };

            match self
                .head
                .compare_exchange_weak(head, node, Ordering::Release, Ordering::Relaxed)
            {
                Ok(_) => return,
                Err(actual) => head = actual,
            }
        }
    }

    pub fn pop(&self) -> Option<u64> {
        self.pop_guarded_with_hook(|_, _| {})
    }

    pub fn pop_guarded_with_hook<F>(&self, mut hook: F) -> Option<u64>
    where
        F: FnMut(*mut Node, *mut Node),
    {
        let guard = self.registry.guard()?;

        loop {
            let head = self.head.load(Ordering::Acquire);
            if head.is_null() {
                return None;
            }

            guard.protect(head);
            if self.head.load(Ordering::SeqCst) != head {
                continue;
            }

            // SAFETY: `head` защищён hazard-указателем `guard` и перепроверен `SeqCst`-чтением `self.head`.
            let next = unsafe { (*head).next.load(Ordering::Acquire) };
            hook(head, next);

            if self
                .head
                .compare_exchange(head, next, Ordering::SeqCst, Ordering::Acquire)
                .is_ok()
            {
                // SAFETY: узел ещё защищён `guard` и уже отцеплен от стека этим потоком.
                let value = unsafe { (*head).value.load(Ordering::Relaxed) };
                guard.clear();
                // SAFETY: `head` отцеплен от стека, а `guard` принадлежит текущему потоку.
                unsafe { self.registry.retire(guard.slot(), head) };
                return Some(value);
            }
        }
    }

    /// # Safety
    /// Демонстрационный naive-метод без hazard pointers; безопасен только при отсутствии
    /// конкурентного переиспользования памяти (либо в контролируемом ABA-сценарии).
    pub unsafe fn pop_naive(&self) -> Option<u64> {
        // SAFETY: делегируем контракт вызывающего в `pop_with_hook`.
        unsafe { self.pop_with_hook(|_, _| {}) }
    }

    /// # Safety
    /// См. `pop_naive`: узел возвращается в пул сразу после CAS без защиты от ABA.
    pub unsafe fn pop_with_hook<F>(&self, mut hook: F) -> Option<u64>
    where
        F: FnMut(*mut Node, *mut Node),
    {
        loop {
            let head = self.head.load(Ordering::Acquire);
            if head.is_null() {
                return None;
            }

            // SAFETY: все узлы живут в `NodePool` до разрушения стека (повторное использование
            // намеренно демонстрирует ABA в naive-режиме).
            let next = unsafe { (*head).next.load(Ordering::Acquire) };
            hook(head, next);

            if self
                .head
                .compare_exchange(head, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                // SAFETY: узел выделен пулом и не освобождается ОС до `Drop` пула; поле `value` атомарно.
                let value = unsafe { (*head).value.load(Ordering::Relaxed) };
                // SAFETY: `head` снят с вершины стека и возвращается в список свободных узлов пула.
                unsafe { self.pool.release(head) };
                return Some(value);
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        self.head.load(Ordering::Acquire).is_null()
    }

    fn drain_with(&self, mut pop: impl FnMut(&Self) -> Option<u64>) -> u64 {
        let mut sum = 0;
        let limit = self.pool.allocated();
        for _ in 0..limit {
            match pop(self) {
                Some(value) => sum += value,
                None => break,
            }
        }
        sum
    }

    pub fn drain_sum(&self) -> u64 {
        self.drain_with(Self::pop)
    }

    /// # Safety
    /// Контракт вызова совпадает с `pop_naive`: без конкурентных читателей и
    /// переиспользования памяти.
    pub unsafe fn drain_sum_naive(&self) -> u64 {
        // SAFETY: вызывающий гарантирует контракт `pop_naive` (нет конкурентных читателей).
        self.drain_with(|s| unsafe { s.pop_naive() })
    }
}

impl Drop for TreiberStack {
    fn drop(&mut self) {
        let mut current = *self.head.get_mut();
        let limit = self.pool.allocated();
        for _ in 0..limit {
            if current.is_null() {
                break;
            }
            // SAFETY: в `Drop` у нас эксклюзивный `&mut self`, конкурентного доступа к узлам нет.
            let next = unsafe { *(*current).next.get_mut() };
            // SAFETY: `current` больше не достижим из стека и возвращается в `NodePool`.
            unsafe { self.pool.release(current) };
            current = next;
        }
    }
}
