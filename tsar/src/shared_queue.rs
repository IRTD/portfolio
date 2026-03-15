use std::{
    collections::VecDeque,
    sync::{Arc, RwLock},
};

pub struct SharedQueue<T> {
    queue: Arc<RwLock<VecDeque<T>>>,
}

impl<T> Clone for SharedQueue<T> {
    fn clone(&self) -> Self {
        Self {
            queue: self.queue.clone(),
        }
    }
}

impl<T> SharedQueue<T> {
    pub fn new() -> Self {
        SharedQueue {
            queue: Arc::default(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.queue.read().unwrap().is_empty()
    }

    pub fn push(&self, item: T) {
        self.queue.write().unwrap().push_back(item);
    }

    pub fn pop(&self) -> Option<T> {
        self.queue.write().unwrap().pop_front()
    }

    pub fn clear(&self) {
        self.queue.write().unwrap().clear();
    }
}
