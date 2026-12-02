use clap::Parser;
use guerite_assembly::NativeRuntimeFactory;
use guerite_runtime::{Runtime, RuntimeError, init_logging, load_settings};

#[derive(Debug, Parser)]
#[command(name = "guerite")]
#[command(about = "Native Guerite runtime")]
struct Cli {
    /// Validate environment and configuration without connecting to Docker or starting runtime I/O.
    #[arg(long)]
    check: bool,
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    if let Err(error) = run(cli).await {
        eprintln!("guerite: {error}");
        std::process::exit(1);
    }
}

async fn run(cli: Cli) -> Result<(), RuntimeError> {
    let settings = load_settings()?;
    guerite_runtime::validate_configuration(&settings)?;
    guerite_production::ProductionSettings::new(settings.clone())
        .map_err(|error| RuntimeError::ProductionAssembly(error.to_string()))?;
    init_logging(&settings.log_level)?;
    if cli.check {
        tracing::info!("configuration valid");
        return Ok(());
    }
    let mut runtime = Runtime::from_factory(&NativeRuntimeFactory::default()).await?;
    let result = runtime.run().await;
    let shutdown = runtime.shutdown().await;
    result.and(shutdown)
}
