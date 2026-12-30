use tokio_postgres::{
    Row,
    types::{FromSql, Type},
};

mod support;

const TEST_QUERIES: &[&str] = &[
    "SELECT 1;",
    "CREATE TABLE users(id SERIAL PRIMARY KEY, name TEXT NOT NULL, email TEXT, age INTEGER);",
    "INSERT INTO users (name, email, age) VALUES ('magnus', 'magnus.s.juul@proton.me', 30);",
    "SELECT * FROM users;",
];
struct RawValue(Vec<u8>);

impl<'a> FromSql<'a> for RawValue {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(raw.to_vec()))
    }

    fn accepts(_ty: &Type) -> bool {
        true
    }
}

fn comparable_row(row: &Row) -> (Vec<(&str, &Type)>, Vec<Option<Vec<u8>>>) {
    let columns = row
        .columns()
        .iter()
        .map(|column| (column.name(), column.type_()))
        .collect();

    let values = (0..row.len())
        .map(|index| row.get::<_, Option<RawValue>>(index).map(|value| value.0))
        .collect();

    (columns, values)
}

fn compare_rows_returned(postgres_rows: Vec<Row>, pledge_rows: Vec<Row>) {
    let postgres = postgres_rows.iter().map(comparable_row).collect::<Vec<_>>();

    let pledge = pledge_rows.iter().map(comparable_row).collect::<Vec<_>>();

    assert_eq!(postgres, pledge);
}
async fn connect_to_dbs()
-> Result<(tokio_postgres::Client, tokio_postgres::Client), tokio_postgres::Error> {
    let postgres_client =
        match support::client::create_client("postgres://postgres:test123@localhost:5432/").await {
            Ok(client) => client,
            Err(err) => return Err(err),
        };
    let pledge_client =
        match support::client::create_client("postgres://postgres:test123@localhost:5434/").await {
            Ok(client) => client,
            Err(err) => return Err(err),
        };
    Ok((postgres_client, pledge_client))
}

#[tokio::test]
async fn differential_tests() {
    let (postgres_client, pledge_client) = match connect_to_dbs().await {
        Ok(clients) => clients,
        Err(err) => panic!(
            "This should not happen, the clients did not get connected to: {:?}",
            err
        ),
    };

    for query in TEST_QUERIES {
        let postgres_rows = match postgres_client.query(*query, &[]).await {
            Ok(rows) => rows,
            Err(err) => {
                println!("{:?}", err);
                return assert!(false);
            }
        };
        let pledge_rows = match pledge_client.query(*query, &[]).await {
            Ok(rows) => rows,
            Err(err) => {
                println!("{:?}", err);
                return assert!(false);
            }
        };
        compare_rows_returned(postgres_rows, pledge_rows);
    }

    assert!(true)
}
