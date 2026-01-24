use std::path::PathBuf;
use std::time::Instant;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use typedb_driver::{Credentials, DriverOptions, TransactionType, TypeDBDriver};
use typedb_driver::transaction::{QueryInputEntry, QueryInputRow, QueryInputs};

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

    /// Load data using INPUTS stage with a query and TSV file
    Inputs {
        /// Name of the database
        #[arg(short, long)]
        database: String,

        /// Path to the query .tql file
        #[arg(short, long)]
        query: PathBuf,

        /// Path to the inputs .TSV file
        #[arg(short, long)]
        tsv: PathBuf,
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
            query,
            tsv: TSV,
        } => {
            run_inputs_command(&cli.address, &database, &query, &TSV).await?;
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
        println!("Executing query {}/{}...", i + 1, queries.len());
        transaction
            .query(query)
            .await
            .with_context(|| format!("Failed to execute query {}: {}", i + 1, query))?;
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
    query_path: &PathBuf,
    TSV_path: &PathBuf,
) -> Result<()> {
    let query = std::fs::read_to_string(query_path)
        .with_context(|| format!("Failed to read query file: {}", query_path.display()))?;

    let TSV_content = std::fs::read_to_string(TSV_path)
        .with_context(|| format!("Failed to read TSV file: {}", TSV_path.display()))?;

    // Parse TSV: each line is a row, fields separated by commas
    let rows: Vec<QueryInputRow> = TSV_content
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
        println!("No data found in TSV file");
        return Ok(());
    }

    let inputs = QueryInputs(rows);
    println!("Loaded {} rows from TSV", inputs.0.len());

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

    println!("Executing query with inputs...");
    transaction
        .query_with_inputs(&query, inputs)
        .await
        .with_context(|| "Failed to execute query with inputs")?;

    transaction.commit().await?;
    let elapsed = start.elapsed();

    println!("Successfully loaded data into database '{}' in {:.2?}", database, elapsed);

    Ok(())
}
