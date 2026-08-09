#[macro_use]
pub mod macros;

pub mod cli;
pub mod config;
pub mod metrics;
pub mod network;
pub mod scenarios;
pub mod utils;

use config::Config;
use utils::fs::load_payloads;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScenarioChoice {
    PeerToPeer,
    Broadcast,
}

fn scenario_from_args(
    args: impl IntoIterator<Item = String>,
) -> Result<Option<ScenarioChoice>, String> {
    let mut args = args.into_iter();
    let _program = args.next();
    let Some(flag) = args.next() else {
        return Ok(None);
    };
    if flag != "--scenario" {
        return Err(format!("unknown argument: {flag}"));
    }
    let value = args
        .next()
        .ok_or_else(|| "--scenario requires 1 or 2".to_string())?;
    if args.next().is_some() {
        return Err("unexpected extra arguments".to_string());
    }
    match value.as_str() {
        "1" => Ok(Some(ScenarioChoice::PeerToPeer)),
        "2" => Ok(Some(ScenarioChoice::Broadcast)),
        _ => Err(format!("invalid scenario '{value}'; expected 1 or 2")),
    }
}

async fn execute_scenario(choice: ScenarioChoice, config: Config) -> Result<(), String> {
    config.validate()?;
    let payloads = load_payloads(&config)?;
    match choice {
        ScenarioChoice::PeerToPeer => scenarios::scenario_1::run_scenario_1(config, payloads).await,
        ScenarioChoice::Broadcast => scenarios::scenario_2::run_scenario_2(config, payloads).await,
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("{}", "=".repeat(85));
    println!("🛡️  RUST-V BENCHMARK SUITE INITIATED");
    println!("{}", "=".repeat(85));

    let Some(config) = Config::load_or_generate()? else {
        return Ok(());
    };
    if let Some(choice) = scenario_from_args(std::env::args())? {
        execute_scenario(choice, config).await?;
        return Ok(());
    }

    loop {
        let choice = cli::show_menu();
        match choice.trim() {
            "1" => {
                execute_scenario(ScenarioChoice::PeerToPeer, config.clone()).await?;
                break;
            }
            "2" => {
                execute_scenario(ScenarioChoice::Broadcast, config.clone()).await?;
                break;
            }
            "3" => cli::print_tutorial(),
            "0" => {
                println!("👋 Benchmark suite shutting down. Goodbye!");
                break;
            }
            _ => println!("❌ Invalid selection. Please enter 0, 1, 2, or 3."),
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_string()).collect()
    }

    #[test]
    fn no_arguments_preserves_interactive_mode() {
        assert_eq!(scenario_from_args(args(&["risepulse"])), Ok(None));
    }

    #[test]
    fn parses_non_interactive_scenario() {
        assert_eq!(
            scenario_from_args(args(&["risepulse", "--scenario", "1"])),
            Ok(Some(ScenarioChoice::PeerToPeer))
        );
        assert_eq!(
            scenario_from_args(args(&["risepulse", "--scenario", "2"])),
            Ok(Some(ScenarioChoice::Broadcast))
        );
    }

    #[test]
    fn rejects_invalid_or_extra_arguments() {
        assert!(scenario_from_args(args(&["risepulse", "--scenario", "3"])).is_err());
        assert!(scenario_from_args(args(&["risepulse", "--scenario"])).is_err());
        assert!(scenario_from_args(args(&["risepulse", "--other", "1"])).is_err());
        assert!(scenario_from_args(args(&["risepulse", "--scenario", "1", "extra"])).is_err());
    }
}
