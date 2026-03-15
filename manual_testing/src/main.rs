use std::{
    io::Write,
    net::TcpListener,
    sync::{Arc, Mutex},
    thread::sleep,
    time::Duration,
};

use tsar::*;

fn main() {
    std::thread::spawn(setup_mock_server);
    sleep(Duration::from_secs(1));
    let runtime = Executor::new();

    runtime.spawn(async {
        let read: Arc<Mutex<String>> = Arc::default();
        TcpStream::connect("127.0.0.1:8080", read.clone())
            .unwrap()
            .await;
        println!("Stream One finished");
        dbg!(read);
    });
    runtime.spawn(async {
        let read: Arc<Mutex<String>> = Arc::default();
        TcpStream::connect("127.0.0.1:8080", read.clone())
            .unwrap()
            .await;
        println!("Stream Two finished");
        dbg!(read);
    });

    runtime.block_until_completion();
}

fn setup_mock_server() {
    println!("Starting server...");
    let listener = TcpListener::bind("127.0.0.1:8080").unwrap();
    loop {
        let (mut stream, _) = listener.accept().unwrap();
        std::thread::spawn(move || {
            println!("Connected");
            sleep(Duration::from_secs(2));
            stream.write(b"Hello").unwrap();
            println!("Wrote Content");
        });
    }
}
