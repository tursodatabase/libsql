use fallible_iterator::FallibleIterator;
use libsql_sqlite3_parser::lexer::sql::Parser;

fn parse_one(sql: &str) -> String {
    let mut parser = Parser::new(sql.as_bytes());
    let cmd = parser
        .next()
        .unwrap()
        .unwrap_or_else(|| panic!("no statement parsed from {sql}"));
    assert!(parser.next().unwrap().is_none());
    cmd.to_string()
}

fn assert_round_trip(sql: &str, formatted: &str) {
    let once = parse_one(sql);
    assert_eq!(once, formatted);
    assert_eq!(parse_one(&once), formatted);
}

#[test]
fn parses_and_round_trips_aggregate_order_by() {
    for (sql, formatted) in [
        (
            "SELECT group_concat(name ORDER BY pos) FROM t;",
            "SELECT group_concat (name ORDER BY pos) FROM t;",
        ),
        (
            "SELECT group_concat(name ORDER BY pos DESC, name) FROM t;",
            "SELECT group_concat (name ORDER BY pos DESC, name) FROM t;",
        ),
    ] {
        assert_round_trip(sql, formatted);
    }
}

#[test]
fn parses_and_round_trips_distinct_aggregate_order_by() {
    assert_round_trip(
        "SELECT group_concat(DISTINCT name ORDER BY pos) FROM t;",
        "SELECT group_concat (DISTINCT name ORDER BY pos) FROM t;",
    );
}

#[test]
fn parses_and_round_trips_aggregate_order_by_with_filter() {
    assert_round_trip(
        "SELECT group_concat(name ORDER BY pos) FILTER (WHERE pos > 0) FROM t;",
        "SELECT group_concat (name ORDER BY pos) FILTER (WHERE pos > 0) FROM t;",
    );
}
