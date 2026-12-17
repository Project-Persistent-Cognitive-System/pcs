use std::{future::Future, pin::Pin};

/// An object-safe asynchronous return value that can be moved between threads.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
