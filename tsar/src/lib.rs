#![allow(unused)]

mod shared_queue;

use epoll::{ControlOptions, Event};
use shared_queue::SharedQueue;
use std::{
    cell::RefCell,
    collections::HashMap,
    io::Read,
    os::fd::{AsRawFd, BorrowedFd, RawFd},
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
    time::Instant,
};

pub struct Poller {
    epoll_fd: RawFd,
}

impl Poller {
    pub fn new() -> std::io::Result<Self> {
        let epoll_fd = epoll::create(true)?;
        Ok(Poller { epoll_fd })
    }

    pub fn register_fd(&self, fd: RawFd, op: ControlOptions, event: Event) -> std::io::Result<()> {
        epoll::ctl(self.epoll_fd, op, fd, event)
    }

    pub fn wait(&self, events: &mut Events) -> std::io::Result<()> {
        epoll::wait(self.epoll_fd, -1, &mut events.event_list).unwrap();
        Ok(())
    }
}

#[derive(Debug)]
pub struct Events {
    event_list: [Event; 1024],
    i: usize,
}

impl Events {
    pub fn new() -> Self {
        Events {
            event_list: [Event::new(epoll::Events::empty(), 0); 1024],
            i: 0,
        }
    }

    pub fn clear(&mut self) {
        self.event_list = [Event::new(epoll::Events::empty(), 0); 1024];
        self.i = 0;
    }

    pub fn push(&mut self, event: Event) {
        self.event_list[self.i] = event;
        self.i += 1;
    }
}

pub struct Task<'a> {
    task_queue: SharedQueue<Arc<Task<'a>>>,
    task_future: RefCell<TaskFuture<'a>>,
}

impl<'a> Task<'a> {
    pub fn poll(self: Arc<Self>) {
        let self_ptr = Arc::into_raw(self.clone()).cast::<()>();
        let waker = unsafe { Waker::from_raw(RawWaker::new(self_ptr, create_arc_task_vtable())) };
        let mut context = Context::from_waker(&waker);

        self.task_future.borrow_mut().poll(&mut context);
    }

    pub fn spawn<F>(future: F, task_queue: &SharedQueue<Arc<Task<'a>>>)
    where
        F: Future<Output = ()> + 'a,
    {
        let task = Arc::new(Task {
            task_future: RefCell::new(TaskFuture::new(future)),
            task_queue: task_queue.clone(),
        });
        task_queue.push(task);
    }

    fn schedule(self: &Arc<Self>) {
        self.task_queue.push(self.clone());
    }
}

fn create_arc_task_vtable() -> &'static RawWakerVTable {
    &RawWakerVTable::new(
        clone_arc_task_raw,
        wake_arc_task_vtable,
        wake_by_ref_arc_task_vtable,
        drop_arc_task_vtable,
    )
}

unsafe fn clone_arc_task_raw(data: *const ()) -> RawWaker {
    #[allow(unsafe_op_in_unsafe_fn)]
    // Use ManuallyDrop to prevent Arc counter from decreasing when _arc goes out of scope
    let _arc = std::mem::ManuallyDrop::new(Arc::from_raw(data.cast::<Task>()));
    let _arc_clone: std::mem::ManuallyDrop<_> = _arc.clone();
    RawWaker::new(data, create_arc_task_vtable())
}

unsafe fn drop_arc_task_vtable(data: *const ()) {
    #[allow(unsafe_op_in_unsafe_fn)]
    drop(Arc::from_raw(data.cast::<Task>()))
}

unsafe fn wake_arc_task_vtable(data: *const ()) {
    #[allow(unsafe_op_in_unsafe_fn)]
    let arc = Arc::from_raw(data.cast::<Task>());
    Task::schedule(&arc);
}

unsafe fn wake_by_ref_arc_task_vtable(data: *const ()) {
    #[allow(unsafe_op_in_unsafe_fn)]
    // Use ManuallyDrop to prevent Arc counter from decreasing when _arc goes out of scope
    let _arc = std::mem::ManuallyDrop::new(Arc::from_raw(data.cast::<Task>()));
    Task::schedule(&_arc);
}

pub struct TaskFuture<'a> {
    future: Pin<Box<dyn Future<Output = ()> + 'a>>,
    poll: Poll<()>,
}

impl<'a> TaskFuture<'a> {
    pub fn new<F>(future: F) -> Self
    where
        F: Future<Output = ()> + 'a,
    {
        TaskFuture {
            future: Box::pin(future),
            poll: Poll::Pending,
        }
    }

    pub fn poll(&mut self, cx: &mut Context<'_>) {
        if self.poll.is_pending() {
            self.poll = self.future.as_mut().poll(cx);
        }
    }
}

pub struct Reactor {
    poller: Poller,
    events: Events,
    waker_map: HashMap<usize, Waker>,
    current_key: usize,
}

thread_local! {
    pub static REACTOR: RefCell<Reactor> = RefCell::new(Reactor {
        poller: Poller::new().expect("Could not initialize OS async i/o context"),
        events: Events::new(),
        waker_map: HashMap::new(),
        current_key: 0,
    })
}

impl Reactor {
    pub fn register_fd(
        &mut self,
        waker: Waker,
        fd: RawFd,
        op: ControlOptions,
        mut event: Event,
    ) -> std::io::Result<()> {
        let key = self.current_key;
        event.data = key as u64;
        self.poller.register_fd(fd, op, event)?;
        self.waker_map.insert(key, waker);

        Ok(())
    }

    pub fn deregister_waker(&mut self, key: usize) {
        self.waker_map.remove(&key);
    }

    pub fn block_until_events(&mut self) -> std::io::Result<()> {
        if self.waker_map.is_empty() {
            return Ok(());
        }

        self.events.clear();
        self.poller.wait(&mut self.events)?;

        for event in self.events.event_list.iter() {
            if let Some(waker) = self.waker_map.get(&(event.data as usize)) {
                waker.wake_by_ref();
            }
        }

        Ok(())
    }

    pub fn next_key(&mut self) -> usize {
        let x = self.current_key;
        self.current_key += 1;

        x
    }
}

pub struct Executor<'a> {
    queue: SharedQueue<Arc<Task<'a>>>,
}

impl<'a> Executor<'a> {
    pub fn new() -> Self {
        Executor {
            queue: SharedQueue::new(),
        }
    }

    pub fn spawn<F>(&self, future: F)
    where
        F: Future<Output = ()> + 'a,
    {
        Task::spawn(future, &self.queue)
    }

    pub fn block_until_completion(&self) {
        loop {
            while let Some(task) = self.queue.pop() {
                task.poll();
            }

            REACTOR.with_borrow_mut(|r| r.block_until_events().unwrap());

            if self.queue.is_empty() {
                break;
            }
        }
    }
}

pub struct TcpStream {
    stream: std::net::TcpStream,
    read: Arc<Mutex<String>>,
    event_key: Option<usize>,
}

impl TcpStream {
    pub fn connect<A: std::net::ToSocketAddrs>(
        addr: A,
        read: Arc<Mutex<String>>,
    ) -> std::io::Result<Self> {
        let stream = std::net::TcpStream::connect(addr)?;
        stream.set_nonblocking(true);
        Ok(Self {
            stream,
            read,
            event_key: None,
        })
    }
}

impl Future for TcpStream {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut read = String::new();
        let poll = match self.stream.read_to_string(&mut read) {
            Ok(_) => {
                if let Some(key) = self.event_key {
                    REACTOR.with_borrow_mut(|r| {
                        r.deregister_waker(key);
                    });
                }
                *self.read.lock().unwrap() = read;
                Poll::Ready(())
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                REACTOR.with_borrow_mut(|r| {
                    let key = self.event_key.unwrap_or_else(|| {
                        let key = r.next_key();
                        self.event_key = Some(key);
                        key
                    });

                    r.register_fd(
                        cx.waker().clone(),
                        self.stream.as_raw_fd(),
                        ControlOptions::EPOLL_CTL_ADD,
                        Event::new(
                            epoll::Events::EPOLLIN | epoll::Events::EPOLLONESHOT,
                            key as u64,
                        ),
                    )
                    .unwrap();
                });
                Poll::Pending
            }
            Err(e) => panic!("{}", e),
        };
        poll
    }
}
