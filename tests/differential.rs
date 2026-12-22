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
    let query = "SELECT 1;";
    let postgres_rows = match postgrest_client.query(query, &[]).await {
        Ok(rows) => rows,
        Err(err) => {
            println!("{:?}", err);
            return assert!(false);
        }
    };
    let pledge_rows = match pledge_client.query(query, &[]).await {
        Ok(rows) => rows,
        Err(err) => {
            println!("{:?}", err);
            return assert!(false);
        }
    };
    for row in postgres_rows {
        println!("postgres row: {:?}", row);
    }
    for row in pledge_rows {
        println!("pledge row: {:?}", row);
    }
    assert!(true)
}
