use tokio_postgres;

#[tokio::main]
pub async fn create_client(
    connection_str: &str,
) -> Result<
    (
        tokio_postgres::Client,
        tokio_postgres::Connection<tokio_postgres::Socket, tokio_postgres::tls::NoTlsStream>,
    ),
    tokio_postgres::Error,
> {
    let client = tokio_postgres::connect(connection_str, tokio_postgres::NoTls).await?;
    println!("maoam");
    Ok(client)
}
