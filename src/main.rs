use std::path::PathBuf;
use std::time::Instant;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use typedb_driver::{Credentials, DriverOptions, TransactionType, TypeDBDriver};
use typedb_driver::transaction::{QueryInputEntry, QueryInputRow, QueryInputs};
use futures_util::StreamExt;
#[derive(Parser)]
#[command(name = "rowbot")]
#[command(about = "A CLI tool for loading data into TypeDB", long_about = None)]
struct Cli {
    /// TypeDB server address
    #[arg(long, default_value = "localhost:1729")]
    address: String,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Create a database and load schema from a .tql file
    Schema {
        /// Name of the database to create
        #[arg(short, long)]
        database: String,

        /// Path to the schema .tql file
        #[arg(short, long)]
        schema: PathBuf,
    },

    /// Load data from a .tql file (queries delimited by 'end;')
    Data {
        /// Name of the database
        #[arg(short, long)]
        database: String,

        /// Path to the data .tql file
        #[arg(short = 'f', long)]
        file: PathBuf,
    },

    /// Load data using INPUTS stage with query and TSV file pairs
    Inputs {
        /// Name of the database
        #[arg(short, long)]
        database: String,

        /// Path to query .tql files (can be specified multiple times)
        #[arg(short, long, action = clap::ArgAction::Append)]
        query: Vec<PathBuf>,

        /// Path to inputs .TSV files (can be specified multiple times, paired with queries)
        #[arg(short, long, action = clap::ArgAction::Append)]
        tsv: Vec<PathBuf>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Schema { database, schema } => {
            run_schema_command(&cli.address, &database, &schema).await?;
        }
        Commands::Data { database, file } => {
            run_data_command(&cli.address, &database, &file).await?;
        }
        Commands::Inputs {
            database,
            query: queries,
            tsv: tsvs,
        } => {
            run_inputs_command(&cli.address, &database, &queries, &tsvs).await?;
        }
    }

    Ok(())
}

async fn run_schema_command(address: &str, database: &str, schema_path: &PathBuf) -> Result<()> {
    let schema_content = std::fs::read_to_string(schema_path)
        .with_context(|| format!("Failed to read schema file: {}", schema_path.display()))?;

    println!("Connecting to TypeDB at {}...", address);
    let driver = TypeDBDriver::new(
        address,
        Credentials::new("admin", "password"),
        DriverOptions::new(false, None)?,
    )
    .await
    .with_context(|| format!("Failed to connect to TypeDB at {}", address))?;

    // Check if database exists and delete it
    if driver.databases().contains(database).await? {
        println!("Database '{}' already exists, deleting...", database);
        driver.databases().get(database).await?.delete().await?;
    }

    // Create the database
    println!("Creating database '{}'...", database);
    driver.databases().create(database).await?;

    // Open a schema transaction and define the schema
    println!("Loading schema...");
    let start = Instant::now();
    let transaction = driver
        .transaction(database, TransactionType::Schema)
        .await?;

    transaction.query(&schema_content).await?;
    transaction.commit().await?;
    let elapsed = start.elapsed();

    println!("Schema loaded successfully into database '{}' in {:.2?}", database, elapsed);

    Ok(())
}

async fn run_data_command(address: &str, database: &str, file_path: &PathBuf) -> Result<()> {
    let file_content = std::fs::read_to_string(file_path)
        .with_context(|| format!("Failed to read data file: {}", file_path.display()))?;

    // Split queries by 'end;' delimiter and filter empty ones
    let queries: Vec<&str> = file_content
        .split("end;")
        .map(|q| q.trim())
        .filter(|q| !q.is_empty())
        .collect();

    if queries.is_empty() {
        println!("No queries found in file");
        return Ok(());
    }

    println!("Found {} queries in file", queries.len());

    println!("Connecting to TypeDB at {}...", address);
    let driver = TypeDBDriver::new(
        address,
        Credentials::new("admin", "password"),
        DriverOptions::new(false, None)?,
    )
    .await
    .with_context(|| format!("Failed to connect to TypeDB at {}", address))?;

    // Open a write transaction for data operations
    println!("Loading data into database '{}'...", database);
    let start = Instant::now();
    let transaction = driver
        .transaction(database, TransactionType::Write)
        .await
        .with_context(|| format!("Failed to open transaction on database '{}'", database))?;

    for (i, query) in queries.iter().enumerate() {
        // println!("Executing query {}/{}...", i + 1, queries.len());
        let outputs = transaction
            .query(query)
            .await
            .with_context(|| format!("Failed to execute query {}: {}", i + 1, query))?;
        // println!("- Returned {} rows", outputs.into_rows().count().await);
    }

    transaction.commit().await?;
    let elapsed = start.elapsed();

    println!(
        "Successfully loaded {} queries into database '{}' in {:.2?}",
        queries.len(),
        database,
        elapsed
    );

    Ok(())
}

async fn run_inputs_command(
    address: &str,
    database: &str,
    query_paths: &[PathBuf],
    tsv_paths: &[PathBuf],
) -> Result<()> {
    if query_paths.len() != tsv_paths.len() {
        anyhow::bail!(
            "Number of query files ({}) must match number of TSV files ({})",
            query_paths.len(),
            tsv_paths.len()
        );
    }

    if query_paths.is_empty() {
        println!("No query/TSV pairs provided");
        return Ok(());
    }

    println!("Connecting to TypeDB at {}...", address);
    let driver = TypeDBDriver::new(
        address,
        Credentials::new("admin", "password"),
        DriverOptions::new(false, None)?,
    )
    .await
    .with_context(|| format!("Failed to connect to TypeDB at {}", address))?;

    let start = Instant::now();
    let transaction = driver
        .transaction(database, TransactionType::Write)
        .await
        .with_context(|| format!("Failed to open transaction on database '{}'", database))?;

    for (i, (query_path, tsv_path)) in query_paths.iter().zip(tsv_paths.iter()).enumerate() {
        let query = std::fs::read_to_string(query_path)
            .with_context(|| format!("Failed to read query file: {}", query_path.display()))?;

        let tsv_content = std::fs::read_to_string(tsv_path)
            .with_context(|| format!("Failed to read TSV file: {}", tsv_path.display()))?;

        // Parse TSV: each line is a row, fields separated by tabs
        let rows: Vec<QueryInputRow> = tsv_content
            .lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| {
                let entries: Vec<QueryInputEntry> = line.trim()
                    .split('\t')
                    .map(|field| QueryInputEntry::UnparsedValue(field.trim().to_string()))
                    .collect();
                QueryInputRow(entries)
            })
            .collect();

        if rows.is_empty() {
            println!("No data found in TSV file: {}", tsv_path.display());
            continue;
        }

        let inputs = QueryInputs(rows);
        println!(
            "Executing pair {}/{}: {} with {} rows...",
            i + 1,
            query_paths.len(),
            query_path.display(),
            inputs.0.len()
        );

        let outputs = transaction
            .query_with_inputs(&query, inputs)
            .await
            .with_context(|| format!("Failed to execute query: {}", query_path.display()))?;
        println!("- Returned {} rows", outputs.into_rows().count().await);
    }

    transaction.commit().await?;
    let elapsed = start.elapsed();

    println!(
        "Successfully loaded {} query/TSV pairs into database '{}' in {:.2?}",
        query_paths.len(),
        database,
        elapsed
    );

    Ok(())
}
