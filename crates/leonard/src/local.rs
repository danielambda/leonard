use std::marker::PhantomData;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

type LocalSubscriber<T> = Arc<dyn Fn(&T) + Send + Sync>;

struct LocalInner<T> {
  value: Mutex<Arc<T>>,
  subscribers: Mutex<Vec<(u64, LocalSubscriber<T>)>>,
  next_id: AtomicU64,
}

/// The second lane: local-only UI state.
///
/// This state is mutated directly. It never enters the command queue, is never
/// replayed, and is never touched by a rollback. Persisting it to disk is
/// optional and left to the host (serialize [`LocalState::get`] when needed).
///
/// Cloning a `LocalState` shares the same underlying value.
pub struct LocalState<T: Clone + Send + Sync + 'static> {
  inner: Arc<LocalInner<T>>,
}

impl<T: Clone + Send + Sync + 'static> Clone for LocalState<T> {
  fn clone(&self) -> Self {
    Self { inner: Arc::clone(&self.inner) }
  }
}

impl<T: Clone + Send + Sync + 'static> LocalState<T> {
  pub fn new(value: T) -> Self {
    Self {
      inner: Arc::new(LocalInner {
        value: Mutex::new(Arc::new(value)),
        subscribers: Mutex::new(Vec::new()),
        next_id: AtomicU64::new(1),
      }),
    }
  }

  /// Reads the current value without blocking on commands, storage, or sync.
  pub fn get(&self) -> Arc<T> {
    Arc::clone(&self.inner.value.lock().expect("local state lock poisoned"))
  }

  /// Replaces the value and notifies subscribers.
  pub fn set(&self, value: T) {
    *self.inner.value.lock().expect("local state lock poisoned") = Arc::new(value);
    self.notify();
  }

  /// Mutates the value in place using copy-on-write and notifies subscribers.
  pub fn update(&self, f: impl FnOnce(&mut T)) {
    {
      let mut guard = self.inner.value.lock().expect("local state lock poisoned");
      let value = Arc::make_mut(&mut guard);
      f(value);
    }
    self.notify();
  }

  /// Subscribes to direct changes. Drop the returned handle to unsubscribe.
  pub fn subscribe(&self, callback: impl Fn(&T) + Send + Sync + 'static) -> LocalSubscription<T> {
    let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
    self
      .inner
      .subscribers
      .lock()
      .expect("local subscribers lock poisoned")
      .push((id, Arc::new(callback)));
    LocalSubscription { inner: Arc::downgrade(&self.inner), id, _marker: PhantomData }
  }

  fn notify(&self) {
    let value = self.get();
    let subscribers: Vec<LocalSubscriber<T>> = {
      let guard = self.inner.subscribers.lock().expect("local subscribers lock poisoned");
      guard.iter().map(|(_, cb)| Arc::clone(cb)).collect()
    };
    for callback in subscribers {
      callback(&value);
    }
  }
}

/// Unsubscribes from a [`LocalState`] when dropped.
pub struct LocalSubscription<T: Clone + Send + Sync + 'static> {
  inner: Weak<LocalInner<T>>,
  id: u64,
  _marker: PhantomData<T>,
}

impl<T: Clone + Send + Sync + 'static> Drop for LocalSubscription<T> {
  fn drop(&mut self) {
    if let Some(inner) = self.inner.upgrade() {
      let mut guard = inner.subscribers.lock().expect("local subscribers lock poisoned");
      guard.retain(|(id, _)| *id != self.id);
    }
  }
}
