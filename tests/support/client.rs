use tokio_postgres;

pub async fn create_client(
    connection_str: &str,
) -> Result<tokio_postgres::Client, tokio_postgres::Error> {
    let (client, connection) =
        tokio_postgres::connect(connection_str, tokio_postgres::NoTls).await?;
    tokio::spawn(connection);
    Ok(client)
}
