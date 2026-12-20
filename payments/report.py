"""Print the aggregate table after orchestration finishes."""

from payments.load import connect


def main():
    with connect() as conn, conn.cursor() as cur:
        cur.execute(
            "select * from PAYMENTS.ANALYTICS.MART_DAILY_GATEWAY_METRICS order by payment_date,gateway"
        )
        print(" | ".join(c.name for c in cur.description))
        for row in cur:
            print(" | ".join(map(str, row)))


if __name__ == "__main__":
    main()
