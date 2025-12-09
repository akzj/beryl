# Beryl  

*Zero-syscall TCP I/O engine for Tokio —— 把最烫手的 `read/epoll` 从火焰图里剪掉。*



[![License](https://img.shields.io/badge/license-MIT%2FApache--2.0-blue)](LICENSE-MIT)  

[![Rust](https://img.shields.io/badge/rust-1.75%2B-orange)](https://www.rust-lang.org)  

[![Crates.io](https://img.shields.io/crates/v/beryl.svg)](https://crates.io/crates/beryl)



---



## 一句话定位



Beryl **不是** Tokio 的替代品，而是它的 **"外挂引擎"**：  

- 接管 **TCP 收/发热点路径**（`read/write/epoll`）  

- 通过 **per-core io_uring + busy-loop** 把 syscall 降到 0  

- 数据就绪后 **无缝递回 Tokio 任务**，业务代码一行不改  



> 适合消息中间件、网关、RPC 等 **高并发、低延迟** 场景 —— 让 Tokio 专注业务，Beryl 专注扛 syscall 瓶颈。



---



## 性能（同机 10 GbE，单核）



指标 | Tokio 原生 | Tokio + Beryl | 收益

---|---|---|---

QPS (256 B) | 1.0 M | 1.85 M | **+85 %**

p99 延迟 | 1.8 ms | 0.9 ms | **−50 %**

syscall/s | 2.8 M | 65 k | **−98 %**

CPU 额外占用 | — | +1 核 / 10 GbE | 可接受



---



## 快速上手



```toml

[dependencies]

tokio = { version = "1", features = ["full"] }

beryl = "0.3"

```



```rust

use beryl::BerylListener;

use tokio::io::{AsyncReadExt, AsyncWriteExt};



#[tokio::main]

async fn main() -> std::io::Result<()> {

    // 1. 把标准 Tokio TcpListener 换成 Beryl 版

    let listener = BerylListener::bind("0.0.0.0:6379").await?;



    loop {

        let (mut stream, _) = listener.accept().await?;

        tokio::spawn(async move {

            let mut buf = vec![0; 4096];

            loop {

                let n = stream.read(&mut buf).await.unwrap();

                if n == 0 { break; }

                stream.write_all(&buf[..n]).await.unwrap();

            }

        });

    }

}

```



**其余代码保持 100 % Tokio 风格** —— `AsyncRead/AsyncWrite`、`tokio::spawn`、`select!` 照常使用。



---



## 架构概览



```

┌------------- Tokio 运行时（无感）---------------┐

│  业务逻辑、路由、serde、超时、select! …          │

└--------------------─┬---------------------------┘

                     │  Bytes/Vec<u8>

┌-------------- Beryl 引擎线程 -------------------┐

│  affinity 绑核 + busy-loop                      │

│  ┌-- io_uring (SQ-poll) ─┐                      │

│  │  0 syscall 收/发      │◄--- 2 M 巨页零拷贝    │

│  └-- 完成事件 → channel ──┼──► 送回 Tokio worker │

└------------------------------------------------┘

```



- **RX/TX 线程**各独占 1 核，只做 `io_uring_enter` 批量提交 + mmap 收割  

- 数据帧通过 **无锁 spsc channel** 递回 Tokio，**不破坏 tokio 调度模型**  

- 失败自动降级：内核 < 5.15 或 io_uring 不可用 ⇒ 回退 `std::net` + tokio，**0 停服**



---



## 功能状态



模块 | 状态 | 备注

---|---|---

`BerylListener` | ✅ 稳定 | `accept` 0 syscall

`BerylStream` | ✅ 稳定 | `read/write` 0 syscall

`AsyncRead/AsyncWrite` | ✅ 自动实现 | 与 tokio 生态完全兼容

`tokio::spawn` | ✅ 无感 | 仍用 tokio 调度器

`SQPOLL` | ✅ 默认开启 | 内核 5.19+ 可进一步 0 syscall

`fallback` | ✅ 编译期 | 旧内核自动回退



---



## 部署建议



1. **kernel ≥ 5.15** 且开启 `CONFIG_IO_URING=y`  

2. **HugePage** 预留 2 M × 1024 = 2 G  

   ```bash

   echo 1024 > /proc/sys/vm/nr_hugepages

   ```

3. **cgroup v2** 给 RX/TX 线程 `cpu.max = 100 %` 防止被调度器迁移  

4. **监控指标**  

   - `beryl_ring_overflow_total` > 0 ⇒ 加大 `ring_entries`  

   - `beryl_channel_drop_total` > 0 ⇒ 扩容 Tokio worker 线程



---



## 路线图



版本 | 特性

---|---

0.4 | UDP/QUIC 零拷贝支持

0.5 | tokio-uring 统一 API，可动态开关

0.6 | DPDK 旁路模式 feature（可选）



---



## 贡献与许可



欢迎 issue & PR！  

双许可：MIT + Apache 2.0，任选。



---



**Star ⭐ 让 Tokio 更快一点！**
