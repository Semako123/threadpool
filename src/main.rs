use std::thread::{self, JoinHandle};
use std::sync::{mpsc, Arc, Mutex};

type Job = Box<dyn FnOnce() + Send + 'static>;
struct ThreadPool{
    _workers: Vec<Worker>,
    sender: Option<mpsc::Sender<Job>>
}

impl ThreadPool{
    fn new (n: usize) -> ThreadPool{
        let (tx, rx) = mpsc::channel();
        let lock = Arc::new(Mutex::new(rx));
        let mut _workers: Vec<Worker> = Vec::new();

        for i in 0..n {
            let _rx = Arc::clone(&lock);
            
            let n_thread: JoinHandle<()> = thread::spawn(move || {
                loop{
                    let job:Job = match _rx.lock().unwrap().recv() {
                        Ok(job) => job,
                        Err(_) => break, // sender dropped, exit the loop cleanly
                    };
                    job()
                }  
            });
            _workers.push(Worker{_id: i, _thread:Some(n_thread)});
        }

        Self{_workers, sender:Some(tx)}
    }

    fn execute(&self, operation:Job){
        if let Some(sender) = &self.sender{
            sender.send(operation).unwrap();
        }
    }
}

impl Drop for ThreadPool {
    fn drop(&mut self) { 
        self.sender.take();

        for worker in &mut self._workers {
            if let Some(thread) = worker._thread.take() {
                thread.join().unwrap();
            }
        }
    }
}

struct Worker{
    _id: usize,
    _thread: Option<JoinHandle<()>>
}

fn main() {
    let pool = ThreadPool::new(4);

    for i in 0..8 {
        pool.execute(Box::new(move || {
            println!("task {} running on thread {:?}", i, thread::current().id());
        }));
    }

    // std::thread::sleep(std::time::Duration::from_secs(2));
}