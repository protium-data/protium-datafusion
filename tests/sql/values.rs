//! Numbers, dates, times and patterns in a query.

use datafusion::prelude::{SessionConfig, SessionContext};
use protium_datafusion::session_context;

use super::session::{check, rows};

const PRICES: &str = "CREATE TABLE prices(id INT, price DECIMAL(12, 2), f DOUBLE) AS VALUES
    (1, '1234567.89', '1234567.89'), (2, '1.10', '1.1'), (3, '2.20', '2.5'), (4, '0.30', NULL),
    (5, NULL, '0.3'), (6, '-99999.99', '-99999.99')";

const CALLS: &str = "CREATE TABLE calls(id INT, start TIMESTAMP, stop TIMESTAMP) AS VALUES
    (1, '2026-01-01', '2026-01-01 01:00:00'), (2, '2026-01-01', '2026-01-09'),
    (3, '2026-01-02', '2026-01-04'), (4, '2026-01-02', '2026-01-05'),
    (5, NULL, '2026-01-05'), (6, '2026-01-05', '2026-01-01')";

const ORDERS: &str = "CREATE TABLE orders(id INT, ordered DATE, shipped DATE) AS VALUES
    (1, DATE '2026-01-01', DATE '2026-01-03'), (2, DATE '2026-01-31', DATE '2026-02-05'),
    (3, DATE '1969-12-30', DATE '1970-01-04'), (4, DATE '2026-02-01', NULL)";

#[tokio::test]
async fn differences_of_dates_are_numbers_of_days() {
    let session = session_context(SessionConfig::new());
    rows(&session, ORDERS).await;
    for (query, expected) in [
        (
            "SELECT id FROM orders WHERE shipped - ordered > 3 ORDER BY id",
            &["2", "3"][..],
        ),
        (
            "SELECT id FROM orders WHERE CAST(shipped - ordered AS INT) = 2",
            &["1"],
        ),
        (
            "SELECT id FROM orders WHERE (shipped - ordered) * 2 > 6 ORDER BY id",
            &["2", "3"],
        ),
        (
            "SELECT id FROM orders WHERE shipped - DATE '2026-01-01' BETWEEN 1 AND 9",
            &["1"],
        ),
        (
            "SELECT id FROM orders
                WHERE arrow_cast(shipped, 'Date64') - arrow_cast(ordered, 'Date64') > 3 ORDER BY id",
            &["2", "3"],
        ),
        (
            "SELECT a.id, b.id FROM orders a JOIN orders b ON a.shipped - b.ordered = 33",
            &[],
        ),
        (
            "SELECT max(shipped - ordered), min(ordered - shipped), arrow_typeof(max(shipped - ordered))
                FROM orders",
            &["5 -5 Int64"],
        ),
        (
            "SELECT shipped - ordered, count(*) FROM orders GROUP BY shipped - ordered
                HAVING shipped - ordered > 2",
            &["5 2"],
        ),
    ] {
        assert_eq!(rows(&session, query).await, *expected, "{query}");
    }
    let names = session.sql("SELECT shipped - ordered FROM orders").await;
    let names = names.unwrap().schema().field_names();
    assert_eq!(names, ["orders.shipped - orders.ordered"]);
}

#[tokio::test]
async fn numbers_in_ranges_over_dates_are_days() {
    let sums = |bounds| {
        format!(
            "SELECT id, sum(id) OVER (ORDER BY ordered RANGE BETWEEN {bounds}) FROM orders ORDER BY id"
        )
    };
    let [before, after, both] = [
        sums("7 PRECEDING AND CURRENT ROW"),
        sums("CURRENT ROW AND 30 FOLLOWING"),
        sums("1 PRECEDING AND 1 FOLLOWING"),
    ];
    check(
        &[ORDERS],
        &[
            (&before, &["1 1", "2 2", "3 3", "4 6"]),
            (&after, &["1 3", "2 6", "3 3", "4 4"]),
            (&both, &["1 1", "2 6", "3 3", "4 6"]),
        ],
    )
    .await;

    let session = session_context(SessionConfig::new());
    rows(&session, ORDERS).await;
    for bounds in [
        "INTERVAL '7 days' PRECEDING AND CURRENT ROW",
        "INTERVAL '7' DAY PRECEDING AND CURRENT ROW",
    ] {
        let query = sums(bounds);
        let expected = ["1 1", "2 2", "3 3", "4 6"];
        assert_eq!(rows(&session, &query).await, expected, "{query}");
    }
    let query = "SELECT sum(id) OVER (ORDER BY id RANGE BETWEEN 2 PRECEDING AND CURRENT ROW)
        FROM orders ORDER BY id";
    assert_eq!(rows(&session, query).await, ["1", "3", "6", "9"]);
}

#[tokio::test]
async fn numbers_in_ranges_over_times_need_a_unit() {
    let session = session_context(SessionConfig::new());
    let query = "SELECT sum(v) OVER (ORDER BY t RANGE BETWEEN 7 PRECEDING AND CURRENT ROW)
        FROM (VALUES (TIMESTAMP '2026-01-01', 1)) AS x(t, v)";
    let result = session.sql(query).await.unwrap().collect().await;
    let error = result.unwrap_err().to_string();
    assert!(error.contains("write INTERVAL '7 days'"), "{error}");
}

#[tokio::test]
async fn times_can_be_seen_in_another_zone() {
    check(
        &[],
        &[
            (
                "SELECT TIMESTAMPTZ '2024-01-05T20:00:00Z' AT TIME ZONE 'Asia/Shanghai'",
                &["2024-01-06T04:00:00"],
            ),
            (
                "SELECT date_part('hour', to_timestamp(0) AT TIME ZONE 'America/New_York')",
                &["19"],
            ),
        ],
    )
    .await;

    // Another zone of the session stays as it is.
    let config = SessionConfig::new().set_str("datafusion.execution.time_zone", "Asia/Tokyo");
    let session = session_context(config);
    let query = "SELECT arrow_typeof(now())";
    let expected = [r#"Timestamp(ns, "Asia/Tokyo")"#];
    assert_eq!(rows(&session, query).await, expected);
}

/// Times without a zone are the same with and without the zone of `session_context`.
#[tokio::test]
async fn times_without_a_zone_stay_as_they_are() {
    let ours = session_context(SessionConfig::new());
    for query in [
        "SELECT TIMESTAMP '2024-01-05T20:00:00', arrow_typeof(TIMESTAMP '2024-01-05T20:00:00')",
        "SELECT date_trunc('hour', TIMESTAMP '2024-01-05T20:10:00')",
        "SELECT TIMESTAMP '2024-01-05T20:00:00' < TIMESTAMPTZ '2024-01-05T20:00:00+01:00'",
        "SELECT CAST(to_timestamp(0) AS DATE), extract(epoch FROM to_timestamp('1970-01-02'))",
    ] {
        let plain = rows(&SessionContext::new(), query).await;
        assert_eq!(rows(&ours, query).await, plain, "{query}");
    }
}

/// Checks for which rows a condition is true, and that DataFusion alone finds others.
async fn check_conditions(table: &str, name: &str, conditions: &[(&str, &str)]) {
    for (condition, ids) in conditions {
        let query = format!("SELECT id FROM {name} WHERE {condition} ORDER BY id");
        let ids: Vec<_> = ids.split_whitespace().collect();
        check(&[table], &[(&query, &ids)]).await;
    }
}

#[tokio::test]
async fn decimals_are_compared_with_the_number_in_the_query() {
    let conditions = [
        ("price = 1234567.89", "1"),
        ("price <> 1234567.89", "2 3 4 6"),
        ("-99999.99 = price", "6"),
        ("price IS NOT DISTINCT FROM 1234567.89", "1"),
        ("price IN (1.1, 1234567.89, NULL)", "1 2"),
        (
            "price BETWEEN 1.1 AND 1234567.89 AND NOT price < 1234567.89",
            "1",
        ),
        ("abs(price) = 99999.99", "6"),
        ("CASE price WHEN 1234567.89 THEN true ELSE false END", "1"),
        (
            "EXISTS (SELECT 1 FROM prices p WHERE p.id = prices.id AND p.price = 1234567.89)",
            "1",
        ),
    ];
    check_conditions(PRICES, "prices", &conditions).await;
    let query = "SELECT count(*) FROM prices GROUP BY ROLLUP (price = 1234567.89) ORDER BY 1";
    check(&[PRICES], &[(query, &["1", "1", "4", "6"])]).await;

    let session = session_context(SessionConfig::new());
    rows(&session, PRICES).await;
    for (condition, ids) in [
        ("price <= 1.1", "2 4 6"),
        ("price > 1e-7 AND price < 0.35", "4"),
        ("price < 1e30", "1 2 3 4 6"),
        ("price > 2.2 OR price = 0.3", "1 4"),
        ("price < 3.141592653589793", "2 3 4 6"),
        ("f = 1234567.89", "1"),
        ("id = 2.0", "2"),
        ("price = 3.141592653589793", ""),
        ("price < 99999999999999999999", "1 2 3 4 6"),
        ("price <> 1e20", "1 2 3 4 6"),
    ] {
        let query = format!("SELECT id FROM prices WHERE {condition} ORDER BY id");
        assert_eq!(rows(&session, &query).await.join(" "), ids, "{condition}");
    }
    let query = "SELECT price = 1.1 FROM prices";
    let names = session.sql(query).await.unwrap().schema().field_names();
    assert_eq!(names, ["prices.price = Float64(1.1)"]);
}

/// As floats, like in PostgreSQL and DuckDB. There is no decimal for NaN and 1e300.
#[tokio::test]
async fn decimals_are_compared_with_any_float() {
    let session = session_context(SessionConfig::new());
    let floats = "CREATE TABLE floats(id INT, x DECIMAL(38, 10), f DOUBLE) AS VALUES
        (1, '1.1', '1.1'), (2, '0.3', 'NaN'), (3, '5', '1e300'), (4, '-5', '-Infinity'),
        (5, '1000000000000000', '1e15'), (6, NULL, '1.1'), (7, '0.3', NULL), (8, '0', '-0.0')";
    rows(&session, floats).await;
    for (condition, ids) in [
        ("x = f", "1 5 8"),
        ("x < f", "2 3"),
        ("f <= x", "1 4 5 8"),
        ("x <> f", "2 3 4"),
        ("x IS DISTINCT FROM f", "2 3 4 6 7"),
        ("x IN (f, 0.3)", "1 2 5 7 8"),
        ("x BETWEEN 1.1 AND f", "1 3 5"),
        ("x < 1e300", "1 2 3 4 5 7 8"),
        ("x < 1e30", "1 2 3 4 5 7 8"),
        ("x < 1e-20", "4 8"),
        ("x IN (1e-20, 1.1)", "1"),
        (
            "EXISTS (SELECT 1 FROM floats b WHERE b.f = floats.x AND b.id <> 5)",
            "1 8",
        ),
    ] {
        let query = format!("SELECT id FROM floats WHERE {condition} ORDER BY id");
        assert_eq!(rows(&session, &query).await.join(" "), ids, "{condition}");
    }
}

/// As floats, 0.06 + 0.01 is 0.06999999999999999, and 0.1 * 1.1 is 0.11000000000000001.
#[tokio::test]
async fn decimals_are_compared_with_what_a_calculation_should_give() {
    let session = session_context(SessionConfig::new());
    let parts = "CREATE TABLE parts(id INT, a DECIMAL(15, 2), b DECIMAL(15, 2), r REAL) AS VALUES
        (1, '0.05', '0.04', 0.05), (2, '0.07', '0.70', 0.07), (3, '0.11', '0.10', 0.11),
        (4, '0.30', '0.20', 0.3), (5, '0.08', NULL, 0.08)";
    rows(&session, parts).await;
    let long = "CREATE TABLE long(id INT, x DECIMAL(38, 2), f DOUBLE) AS VALUES
        (1, '1234567890123456789.11', 0.30000000000000004),
        (2, '1234567890123456789.12', 0.12345678901234567), (3, '0.3', 1)";
    rows(&session, long).await;
    for (table, condition, ids) in [
        ("parts", "a BETWEEN 0.06 - 0.01 AND 0.06 + 0.01", "1 2"),
        ("parts", "a >= 0.8 - 0.7", "3 4"),
        ("parts", "a = 0.1 + 0.2", "4"),
        ("parts", "a <> 0.1 + 0.2", "1 2 3 5"),
        ("parts", "a IN (0.1 + 0.2, 0.05)", "1 4"),
        (
            "parts",
            "CASE a WHEN 0.1 + 0.2 THEN true ELSE false END",
            "4",
        ),
        ("parts", "a >= b * 1.1", "1 3 4"),
        ("parts", "a = b * 1.1", "3"),
        ("parts", "a = b / 10.0", "2"),
        (
            "parts",
            "a <= (SELECT max(b) FROM parts) * 0.1 + 0.01",
            "1 2 5",
        ),
        ("parts", "a = r", "1 2 3 4 5"),
        ("parts", "a = 0.11::real", "3"),
        ("parts", "a > 0.11::real", "4"),
        (
            "parts",
            "EXISTS (SELECT 1 FROM parts p WHERE parts.a = p.b * 1.1)",
            "3",
        ),
        // The other decimals keep all their digits.
        ("long", "x IN (0.1 + 0.2, '1234567890123456789.12')", "2 3"),
        ("long", "x IN (1.005, '1234567890123456789.12')", "2"),
        ("long", "x IN (SELECT f FROM long)", "3"),
        ("long", "x < 0.1 + 0.2", ""),
        ("long", "f = '0.12345678901234567'::DECIMAL(17, 17)", "2"),
    ] {
        let query = format!("SELECT id FROM {table} WHERE {condition} ORDER BY id");
        assert_eq!(rows(&session, &query).await.join(" "), ids, "{condition}");
    }
}

/// `ROLLUP` has to find the condition that it groups by.
#[tokio::test]
async fn grouping_knows_a_condition_with_a_decimal() {
    let session = session_context(SessionConfig::new());
    rows(&session, PRICES).await;
    for condition in [
        "price < 10.5",
        "price BETWEEN -1e6 AND 10.5",
        "price IN (1.1)",
    ] {
        let query = format!(
            "SELECT grouping({condition}), count(*) FROM prices GROUP BY ROLLUP ({condition})
                ORDER BY 1, 2"
        );
        let expected = match condition {
            "price IN (1.1)" => ["0 1", "0 1", "0 4", "1 6"],
            _ => ["0 1", "0 1", "0 4", "1 6"],
        };
        assert_eq!(rows(&session, &query).await, expected, "{condition}");
    }
}

/// 20 digits are one of the numbers that identify SIM cards.
#[tokio::test]
async fn numbers_with_many_digits_need_quotes() {
    let session = session_context(SessionConfig::new());
    let cards = "CREATE TABLE cards(id INT, card TEXT, amount DECIMAL(20, 2), small DECIMAL(16, 2))
        AS VALUES (1, '89860123456789012345', '123456789012345678.91', '99999999999999.99'),
        (2, '89860123456789012346', '123456789012345678.92', '1.1')";
    rows(&session, cards).await;
    for condition in [
        "card = 89860123456789012345",
        "card IN (89860123456789012345, 1)",
        "card BETWEEN 89860123456789012345 AND 89860123456789012345",
        "amount = 123456789012345678.91",
        "amount > 123456789012345678.91",
        "amount > 1000000000000000.71",
        "small <= 99999999999999.99",
        "small < 100000000000000 - 0.01",
        // The greatest number often means "no limit".
        "amount = 999999999999999999.99",
        "amount < 999999999999999999.99",
    ] {
        let query = format!("SELECT id FROM cards WHERE {condition}");
        let error = session.sql(&query).await.unwrap().collect().await;
        let error = error.unwrap_err().to_string();
        let advice = match condition.contains("999999999999999999.99") {
            true => "write a greater one, or this one in quotes",
            false => "write it in quotes",
        };
        assert!(error.contains(advice), "{condition}: {error}");
    }
    for condition in [
        "card = '89860123456789012345'",
        "amount = '123456789012345678.91'",
        "id = 1 AND amount < '999999999999999999.99'",
        "id = 1 AND amount < 1e19",
        "id = 1 AND amount BETWEEN 1e15 AND 1.5e17",
        "small = '99999999999999.99'",
        "small > 1e13",
    ] {
        let query = format!("SELECT id FROM cards WHERE {condition}");
        assert_eq!(rows(&session, &query).await, ["1"], "{condition}");
    }
}

#[tokio::test]
async fn differences_of_times_are_compared_with_the_length_of_an_interval() {
    let conditions = [
        ("stop - start <= INTERVAL '3 days'", "1 3 4 6"),
        ("INTERVAL '3 days' < stop - start", "2"),
        ("stop - start < INTERVAL '-3 days'", "6"),
        ("stop - start = INTERVAL '3 days'", "4"),
        (
            "stop - start IS DISTINCT FROM INTERVAL '8 days'",
            "1 3 4 5 6",
        ),
        (
            "stop - start BETWEEN INTERVAL '2 days' AND INTERVAL '3 days'",
            "3 4",
        ),
        (
            "stop - start IN (INTERVAL '2 days', INTERVAL '8 days', NULL)",
            "2 3",
        ),
        ("stop - start > INTERVAL '1 week 1 hour'", "2"),
    ];
    check_conditions(CALLS, "calls", &conditions).await;
    let query = "SELECT count(*) FROM calls GROUP BY start::date
        HAVING max(stop - start) > INTERVAL '3 days'";
    check(&[CALLS], &[(query, &["2"])]).await;

    let session = session_context(SessionConfig::new());
    rows(&session, CALLS).await;
    for (condition, ids) in [
        ("stop - start <= INTERVAL '90 minutes'", "1 6"),
        ("stop - start < INTERVAL '400 years'", "1 2 3 4 6"),
        ("stop <= start + INTERVAL '3 days'", "1 3 4 6"),
        ("now() - start > INTERVAL '1 second'", "1 2 3 4 6"),
        (
            "stop - start <= INTERVAL '1 day' + INTERVAL '24 hours'",
            "1 3 6",
        ),
        (
            "coalesce(stop - start, INTERVAL '0 days') < INTERVAL '2 days'",
            "1 5 6",
        ),
        ("INTERVAL '1 month' = INTERVAL '30 days'", "1 2 3 4 5 6"),
        ("stop - start = NULL", ""),
    ] {
        let query = format!("SELECT id FROM calls WHERE {condition} ORDER BY id");
        assert_eq!(rows(&session, &query).await.join(" "), ids, "{condition}");
    }
}

/// DataFusion alone compares the days before the hours, so that 50 hours are less than 2 days.
#[tokio::test]
async fn intervals_are_compared_by_their_length() {
    let pauses = "CREATE TABLE pauses(id INT, pause INTERVAL) AS VALUES
        (1, INTERVAL '2 days'), (2, INTERVAL '50 hours'), (3, INTERVAL '1 month'), (4, NULL)";
    let conditions = [
        ("pause > INTERVAL '2 days'", "2 3"),
        ("pause = INTERVAL '48 hours'", "1"),
        ("pause <> INTERVAL '30 days'", "1 2"),
        (
            "pause BETWEEN INTERVAL '2 days' AND INTERVAL '3 days'",
            "1 2",
        ),
        ("pause IN (INTERVAL '30 days', INTERVAL '1 day')", "3"),
        ("pause IS DISTINCT FROM INTERVAL '48 hours'", "2 3 4"),
        (
            "EXISTS (SELECT 1 FROM pauses p WHERE p.pause + INTERVAL '2 hours' = pauses.pause)",
            "2",
        ),
    ];
    check_conditions(pauses, "pauses", &conditions).await;

    let session = session_context(SessionConfig::new());
    rows(&session, pauses).await;
    rows(&session, CALLS).await;
    let query = "SELECT c.id, p.id FROM calls c JOIN pauses p ON c.stop - c.start = p.pause";
    assert_eq!(rows(&session, query).await, ["3 1"]);
    let query = "SELECT id FROM pauses WHERE pause = arrow_cast('1 mon', 'Interval(YearMonth)')";
    assert_eq!(rows(&session, query).await, ["3"]);
}

#[tokio::test]
async fn patterns_can_have_a_backslash() {
    let users = r"CREATE TABLE users(id INT, name TEXT) AS VALUES
        (1, 'CORP\ann'), (2, 'CORPann'), (3, 'x corp\ann y'), (4, NULL)";
    let session = session_context(SessionConfig::new());
    rows(&session, users).await;
    for (condition, ids) in [
        (r"name ~ 'CORP\\ann'", "1"),
        (r"name ~* 'corp\\ann'", "1 3"),
        (r"name !~ 'CORP\\ann'", "2 3"),
        (r"name !~* 'CORP\\ann'", "2"),
        (r"regexp_like(name, 'CORP\\ann')", "1"),
        (r"regexp_like(name, 'CORP\\ann', 'i')", "1 3"),
        (r"name ~ '^CORP\\'", "1"),
        (r"name ~ 'CORP\x5Cann'", "1"),
        (r"regexp_like(name, 'CORP\u{5C}ann')", "1"),
        (r"name ~ ('CORP\\' || 'ann')", "1"),
        (r"name ~ '(?x) ^CORP \\ ann  # a comment'", "1"),
        (r"name ~ '\\$'", ""),
        ("name ~ 'CORPann'", "2"),
        (r"name ~ 'CORP.?ann'", "1 2"),
    ] {
        let query = format!("SELECT id FROM users WHERE {condition} ORDER BY id");
        assert_eq!(rows(&session, &query).await.join(" "), ids, "{condition}");
    }
    let query = r"SELECT id FROM users WHERE name ~ 'CORP\\ann'";
    check(&[users], &[(query, &["1"])]).await;
}

#[tokio::test]
async fn numbers_become_the_same_decimals() {
    let conditions = [
        ("nullif(price, 1234567.89) IS NULL", "1 5"),
        (
            "CASE WHEN id = 2 THEN 1234567.89 ELSE price END = 1234567.89",
            "1 2",
        ),
        ("coalesce(f, price) = price", "1 2 4 6"),
        ("price IN (SELECT 1234567.89)", "1"),
        (
            "price <= ANY (SELECT f FROM prices WHERE id = 1)",
            "1 2 3 4 6",
        ),
    ];
    check_conditions(PRICES, "prices", &conditions).await;
    check(
        &[PRICES],
        &[
            ("SELECT CAST(1.005 AS DECIMAL(5, 2))", &["1.01"]),
            ("SELECT TRY_CAST(-1.005 AS DECIMAL(5, 2))", &["-1.01"]),
            (
                "SELECT coalesce(price, 1234567.89) FROM prices WHERE id = 5",
                &["1234567.890000000000000"],
            ),
            (
                "SELECT count(*) FROM (SELECT price FROM prices UNION SELECT 1234567.89)",
                &["6"],
            ),
            (
                "SELECT count(*) FROM (SELECT f FROM prices UNION SELECT price FROM prices)",
                &["7"],
            ),
            (
                "SELECT id FROM prices JOIN (SELECT 1234567.89 AS price) p USING (price)",
                &["1"],
            ),
        ],
    )
    .await;
}
