# spid-rs

A high-performance, concurrent website crawler and mirroring tool written in Rust.

`spid-rs` allows you to quickly download a website for offline viewing while preserving its structure. It features a sophisticated two-phase execution model: first mapping the entire site structure, then downloading all resources with high concurrency and real-time progress tracking.

## Features

- **Concurrent by Design**: Built on `tokio` and `futures` with bounded concurrency to maximize throughput without overwhelming servers.
- **Two-Phase Execution**:
  - **Phase 1 (Mapping)**: Exhaustively crawls the site structure to build a complete manifest of unique resources.
  - **Phase 2 (Download)**: Batches discovered resources into a concurrent download stream with real-time ETA.
- **Robust URL Handling**:
  - URL normalization (removes fragments, strips default ports).
  - Domain locking (stays within the target domain).
  - Safe path generation (hashes query strings to prevent filename issues).
- **Optimized Resource Extraction**: Precompiled CSS selectors for fast discovery of links, images, scripts, and styles.
- **Networking Robustness**: 
  - 10-second request timeouts.
  - Limited redirect policy.
  - Graceful error isolation (individual failures don't stop the crawl).
- **Clean Output**: Re-serializes HTML to ensure structure and metadata fidelity.

## Installation

Ensure you have Rust and Cargo installed.

```bash
git clone https://github.com/yourusername/spid-rs.git
cd spid-rs
cargo build --release
```

The binary will be available at `target/release/spid-rs`.

## Usage

To crawl a website with a depth of 2 (default):

```bash
cargo run -- https://example.com
```

### Options

```bash
Usage: spid-rs [OPTIONS] <URL>

Arguments:
  <URL>  URL to crawl

Options:
  -d, --depth <DEPTH>              Maximum depth to crawl [default: 2]
  -c, --concurrency <CONCURRENCY>  Number of concurrent requests [default: 20]
  -h, --help                       Print help
```

### Example: Custom Depth and Concurrency

```bash
cargo run -- https://example.com --depth 1 --concurrency 50
```

## Project Structure

- `src/main.rs`: Core logic, crawler engine, and CLI interface.
- `Cargo.toml`: Project dependencies and metadata.

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## Contributing

Contributions are welcome! Please feel free to submit a Pull Request.
