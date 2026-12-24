import argparse
import json

from decimal import Decimal, ROUND_HALF_UP, getcontext


getcontext().prec = 80

VWAP_SCALE = Decimal("0.000000000000000001")


def aggregate_capture(filename):

    products = {}

    with open(filename, encoding="utf-8") as capture:

        for line in capture:

            event = json.loads(line)["payload"]

            if event.get("type") != "match":
                continue

            product_id = event["product_id"]
            price = Decimal(event["price"])
            size = Decimal(event["size"])

            if product_id not in products:

                products[product_id] = {
                    "trade_count": 0,
                    "base_volume": Decimal("0"),
                    "quote_volume": Decimal("0"),
                    "min_price": price,
                    "max_price": price,
                }

            metrics = products[product_id]

            metrics["trade_count"] += 1
            metrics["base_volume"] += size
            metrics["quote_volume"] += price * size

            metrics["min_price"] = min(
                metrics["min_price"], price
            )

            metrics["max_price"] = max(
                metrics["max_price"], price
            )

    for metrics in products.values():

        metrics["price_range"] = (
            metrics["max_price"] - metrics["min_price"]
        )

        metrics["vwap"] = (
            metrics["quote_volume"] / metrics["base_volume"]
        ).quantize(
            VWAP_SCALE,
            rounding=ROUND_HALF_UP
        )

    return products


def main():

    parser = argparse.ArgumentParser()
    parser.add_argument("capture_file")
    args = parser.parse_args()

    products = aggregate_capture(args.capture_file)

    total_trades = sum(
        m["trade_count"] for m in products.values()
    )

    total_quote_volume = sum(
        m["quote_volume"] for m in products.values()
    )

    print(f"Distinct products: {len(products)}")
    print(f"Total trades: {total_trades}")
    print(f"Total USD notional: {total_quote_volume}")

    print()

    for product_id, metrics in sorted(products.items()):

        fields = [product_id]

        for value in metrics.values():

            if isinstance(value, Decimal):
                fields.append(format(value, "f"))
            else:
                fields.append(str(value))

        print("\t".join(fields))


if __name__ == "__main__":
    main()
