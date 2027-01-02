/// Use mimalloc as the global allocator. DuckDB allocates heavily and the musl allocator (Alpine
/// runtime image) is notably slow under multi-threaded contention; mimalloc removes that penalty.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    ecphoria_server::run(Vec::new()).await
}
