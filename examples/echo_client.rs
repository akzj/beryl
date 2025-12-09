//! TCP client for testing echo server

use std::io;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

#[tokio::main]
async fn main() -> io::Result<()> {
    let server_addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:8888".to_string());

    println!("Connecting to echo server at {}...", server_addr);

    // Connect to server
    let mut stream = match timeout(Duration::from_secs(5), TcpStream::connect(&server_addr)).await {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            eprintln!("Failed to connect: {}", e);
            return Err(e);
        }
        Err(_) => {
            eprintln!("Connection timeout");
            return Err(io::Error::new(io::ErrorKind::TimedOut, "Connection timeout"));
        }
    };

    println!("✓ Connected to {}", stream.peer_addr()?);

    // Test 1: Simple echo
    println!("\n[Test 1] Simple echo test");
    let test_message = b"Hello, Beryl!";
    stream.write_all(test_message).await?;
    println!("Sent: {}", String::from_utf8_lossy(test_message));

    let mut buf = vec![0; 1024];
    let n = stream.read(&mut buf).await?;
    let response = String::from_utf8_lossy(&buf[..n]);
    println!("Received: {}", response);

    if &buf[..n] == test_message {
        println!("✓ Test 1 passed: Echo successful");
    } else {
        eprintln!("✗ Test 1 failed: Response mismatch");
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Echo response mismatch",
        ));
    }

    // Test 2: Multiple messages
    println!("\n[Test 2] Multiple messages test");
    let messages: Vec<&[u8]> = vec![
        b"Message 1",
        b"Message 2",
        b"Message 3",
    ];

    for (i, msg) in messages.iter().enumerate() {
        stream.write_all(*msg).await?;
        println!("Sent message {}: {}", i + 1, String::from_utf8_lossy(msg));

        let n = stream.read(&mut buf).await?;
        let response = String::from_utf8_lossy(&buf[..n]);
        println!("Received: {}", response);

        if &buf[..n] == *msg {
            println!("✓ Message {} echoed correctly", i + 1);
        } else {
            eprintln!("✗ Message {} echo failed", i + 1);
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Message {} echo failed", i + 1),
            ));
        }

        // Small delay between messages
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Test 3: Large message
    println!("\n[Test 3] Large message test");
    let large_message = vec![b'A'; 8192];
    stream.write_all(&large_message).await?;
    println!("Sent large message: {} bytes", large_message.len());

    let mut received = Vec::new();
    let mut total_received = 0;
    while total_received < large_message.len() {
        let n = stream.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        received.extend_from_slice(&buf[..n]);
        total_received += n;
    }

    println!("Received: {} bytes", total_received);
    if received == large_message {
        println!("✓ Test 3 passed: Large message echoed correctly");
    } else {
        eprintln!("✗ Test 3 failed: Large message mismatch");
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Large message echo failed",
        ));
    }

    // Test 4: Binary data
    println!("\n[Test 4] Binary data test");
    let binary_data: Vec<u8> = (0u8..=255u8).collect();
    stream.write_all(&binary_data).await?;
    println!("Sent binary data: {} bytes", binary_data.len());

    let mut received_binary = Vec::new();
    let mut total = 0;
    while total < binary_data.len() {
        let n = stream.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        received_binary.extend_from_slice(&buf[..n]);
        total += n;
    }

    println!("Received: {} bytes", total);
    if received_binary == binary_data {
        println!("✓ Test 4 passed: Binary data echoed correctly");
    } else {
        eprintln!("✗ Test 4 failed: Binary data mismatch");
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Binary data echo failed",
        ));
    }

    // Test 5: Concurrent writes (stress test)
    println!("\n[Test 5] Concurrent writes test");
    let num_messages = 10;
    let mut total_sent = 0;
    for i in 0..num_messages {
        let msg = format!("Concurrent message {}\n", i);
        total_sent += msg.len();
        stream.write_all(msg.as_bytes()).await?;
    }

    // Read all responses (TCP may combine them)
    let mut total_received = 0;
    while total_received < total_sent {
        let n = stream.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        total_received += n;
    }

    println!("Sent {} bytes, received {} bytes", total_sent, total_received);
    if total_received == total_sent {
        println!("✓ Test 5 passed: All concurrent data echoed");
    } else {
        eprintln!("✗ Test 5 failed: Data mismatch (sent {}, received {})", total_sent, total_received);
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Concurrent messages echo failed",
        ));
    }

    println!("\n✅ All tests passed!");
    println!("Closing connection...");

    // Graceful shutdown
    stream.shutdown().await?;

    Ok(())
}

