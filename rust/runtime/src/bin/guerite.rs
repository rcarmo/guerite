use async_trait::async_trait;
use clap::Parser;
use guerite_runtime::{
    AssemblyContext, ProductionAssembly, Runtime, RuntimeError, RuntimeFactory, ScanReport,
    ScanRequest, Scanner,
};

#[derive(Debug, Parser)]
#[command(name = "guerite")]
#[command(about = "Native Guerite runtime shell (production effects assembly required)")]
struct Cli {
    /// Validate environment/configuration without starting any network or scanner.
    #[arg(long)]
    check: bool,
}

#[derive(Clone, Copy, Debug)]
struct UnavailableScanner;

#[async_trait]
impl Scanner for UnavailableScanner {
    async fn scan(&self, _request: ScanRequest) -> Result<ScanReport, RuntimeError> {
        Err(RuntimeError::ScannerUnavailable(
            "production ScanEngine adapter is not linked".into(),
        ))
    }
}

#[derive(Clone, Copy, Debug)]
struct UnavailableFactory;

#[async_trait]
impl RuntimeFactory for UnavailableFactory {
    type Scanner = UnavailableScanner;

    async fn assemble(
        &self,
        _context: AssemblyContext,
    ) -> Result<ProductionAssembly<Self::Scanner>, RuntimeError> {
        Err(RuntimeError::ProductionAssembly(
            "this scaffold only validates configuration; build the native binary with cargo build --locked --manifest-path rust/assembly/Cargo.toml --bin guerite"
                .into(),
        ))
    }
}

#[tokio::main]
async fn main() -> Result<(), RuntimeError> {
    let cli = Cli::parse();
    let settings = guerite_runtime::load_settings()?;
    guerite_runtime::validate_configuration(&settings)?;
    guerite_runtime::init_logging(&settings.log_level)?;
    if cli.check {
        tracing::info!("configuration valid; production assembly still required");
        return Ok(());
    }
    let mut runtime = Runtime::from_factory(&UnavailableFactory).await?;
    runtime.run().await
}
