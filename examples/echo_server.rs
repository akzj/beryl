//! Example echo server using Beryl

use beryl::BerylListener;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    // Check if io_uring is available
    if beryl::is_io_uring_available() {
        println!("✓ io_uring is available - using zero-syscall mode");
    } else {
        println!("⚠ io_uring not available - using fallback mode");
    }

    // Bind to address
    let listener = BerylListener::bind("0.0.0.0:8888")
        .await
        .expect("Failed to bind");

    println!("Listening on {}", listener.local_addr().unwrap());
    println!("Echo server ready. Connect with: nc localhost 8888");

    loop {
        let (mut stream, addr) = listener
            .accept()
            .await
            .expect("Failed to accept connection");

        println!("Accepted connection from {}", addr);

        tokio::spawn(async move {
            loop {
                // Read using Beryl's native API (use larger buffer for big messages)
                let read_buf = vec![0; 16384];
                let (mut buf, n) = match stream.read(read_buf).await {
                    Ok((_buf, 0)) => {
                        // EOF
                        break;
                    }
                    Ok((buf, n)) => (buf, n),
                    Err(e) => {
                        eprintln!("Read error: {}", e);
                        break;
                    }
                };

                // Truncate buffer to actual bytes read
                buf.truncate(n);

                // Write using Beryl's native API
                if let Err(e) = stream.write(buf).await {
                    eprintln!("Write error: {}", e);
                    break;
                }
            }
            println!("Connection from {} closed", addr);
        });
    }
}

