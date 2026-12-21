mod support;

#[tokio::test]
async fn test() {
    let postgrest_client = match support::client::create_client("asdasd") {
        Ok(client) => client,
        Err(_) => {
            return;
        }
    };
    let pledge_client = match support::client::create_client("asdasd") {
        Ok(client) => client,
        Err(_) => {
            return;
        }
    };
}
