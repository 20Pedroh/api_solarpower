use std::env;

use sqlx::{database, postgres::{self, PgPoolOptions,PgConnectOptions}, Executor};
use tonic::transport::Server;
use dotenv::dotenv;
use tokio;

pub mod services;

use crate::services::{
    MyGreeter,
    solarpower::solarpower_response_server::solarpowerResponseServer
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {

    if env::var_os("RUST_LOG").is_none() {
        env::set_var("RUST_LOG", "actix_web=info");
    }

    dotenv().ok();
    
    let database_url = env::var("DATABASE_URL").expect("DATABASE_URL must be set");

    let pool = PgPoolOptions::new()
        .max_connections(10)
        .after_connect(|conn, _meta| {
            Box::pin(async move {
                conn.execute("SET application_name = 'api_solarpower'; SET search_path = 'public'; SET timezone = 'America/Sao_Paulo';")
                    .await?;
                Ok(())
            })
        })
        .connect(&database_url)
        .await
        .expect("Failed to connect to Postgres");

    let new_database_url = env::var("NEW_DATABASE_URL").expect("NEW_DATABASE_URL must be set");
    
    let new_pool = PgPoolOptions::new()
        .max_connections(10)
        .after_connect(|conn, _meta| {
            Box::pin(async move {
                conn.execute("SET application_name = 'api_solarpower'; SET search_path = 'public'; SET timezone = 'America/Sao_Paulo';")
                    .await?;
                Ok(())
            })
        })
        .connect(&new_database_url)
        .await
        .expect("Failed to connect to Postgres");

    let mssql_database_url = env::var("MSSQL_DATABASE_URL").expect("MSSQL_DATABASE_URL must be set");

    let mssql_pool = PgPoolOptions::new()
        .max_connections(10)
        .after_connect(|conn, _meta| {
            Box::pin(async move {
                conn.execute("SET application_name = 'api_solarpower'; SET search_path = 'public'; SET timezone = 'America/Sao_Paulo';")
                    .await?;
                Ok(())
            })
        })
        .connect(&mssql_database_url)
        .await
        .expect("Failed to connect to Postgres");

    let addr = std::env::var("API_ADDR").expect("ADDR must be set").parse()?;
    let greeter = MyGreeter { pool, new_pool, mssql_pool };

    Server::builder()
        .add_service(solarpowerResponseServer::new(greeter.clone()))
        .serve(addr)
        .await?;
    
    Ok(())
}
