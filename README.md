# kioto

A minimal single-threaded async runtime for ultra-low-latency Linux systems.

## Features

- **Single-threaded**: No synchronization overhead, designed for busy-poll loops
- **Epoll-based**: Direct Linux epoll syscalls for minimal I/O latency
- **Zero-allocation task wake**: Waker caching eliminates allocation on wake
- **Minimal dependencies**: Only `libc` and `thiserror` required
- **Tokio compatibility**: Optional `tokio-compat` feature for `AsyncRead`/`AsyncWrite` trait implementations

## Design Philosophy

kioto is designed for scenarios where every nanosecond counts:

- **No thread synchronization**: All operations are single-threaded
- **No runtime overhead**: Direct epoll syscalls, no abstraction layers
- **Predictable latency**: No background threads, no surprise allocations
- **Linux-only**: We don't pay for cross-platform abstraction we don't need

## Usage

```rust
use kioto::{context, net::TcpListener};

fn main() -> std::io::Result<()> {
    // Create executor
    let mut executor = context::create_executor();

    executor.block_on(async {
        let listener = TcpListener::bind(&"127.0.0.1:8080".parse().unwrap(), true)?;
        
        loop {
            let (mut stream, addr) = listener.accept().await?;
            println!("Connection from {}", addr);
            
            kioto::task::spawn_local(async move {
                // Handle connection
            });
        }
    })
}
```

## Feature Flags

- **`tokio-compat`** (default): Enables `tokio::io::AsyncRead` and `tokio::io::AsyncWrite` trait implementations on kioto types. Disable for zero tokio dependency.

```toml
# With tokio compatibility (default)
kioto = "0.1"

# Without tokio dependency
kioto = { version = "0.1", default-features = false }
```

## Platform Support

**Linux only**. kioto uses epoll directly and has no plans for cross-platform support. If you need Windows or macOS support, use tokio.

## Performance

kioto is designed for ultra-low-latency trading systems where:

- Task spawn: ~50ns (single heap allocation)
- Task wake: ~10ns (no allocation, cached waker)
- Epoll wait: Direct syscall, no abstraction overhead
- I/O readiness: O(1) fd lookup via Vec indexing

## License

MIT
