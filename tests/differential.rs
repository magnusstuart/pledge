mod support;

async fn setup() {}

#[tokio::test]
async fn example_test() {
    let postgrest_client =
        match support::client::create_client("postgres://postgres:test123@localhost:5432/").await {
            Ok(client) => client,
            Err(_) => {
                return assert!(false);
            }
        };
    let pledge_client =
        match support::client::create_client("postgres://postgres:test123@localhost:5433/").await {
            Ok(client) => client,
            Err(_) => {
                return assert!(false);
            }
        };
    assert!(true)
}
