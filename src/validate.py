import argparse
import csv
import shutil
from pathlib import Path

# columns each file must have in its header line
EXPECTED = {
    "orders.csv": ["order_id", "customer_id", "order_status",
                   "order_purchase_timestamp", "order_approved_at",
                   "order_delivered_carrier_date",
                   "order_delivered_customer_date",
                   "order_estimated_delivery_date"],
    "order_items.csv": ["order_id", "order_item_id", "product_id", "seller_id",
                        "shipping_limit_date", "price", "freight_value"],
    "order_payments.csv": ["order_id", "payment_sequential", "payment_type",
                           "payment_installments", "payment_value"],
    "order_reviews.csv": ["review_id", "order_id", "review_score",
                          "review_comment_title", "review_comment_message",
                          "review_creation_date", "review_answer_timestamp"],
}


def check_day(day_dir):
    """Return a list of problems found. Empty list means the day is fine."""
    problems = []
    for name, expected in EXPECTED.items():
        path = day_dir / name
        if not path.exists():
            problems.append(f"{name}: file is missing")
            continue
        with open(path, newline="", encoding="utf-8") as f:
            header = next(csv.reader(f), [])
        missing = [c for c in expected if c not in header]
        if missing:
            problems.append(f"{name}: missing columns {missing}")
    return problems


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--day", required=True, help="yyyy-mm-dd")
    args = parser.parse_args()

    day_dir = Path("data/landing") / args.day
    if not day_dir.exists():
        raise SystemExit(f"No folder {day_dir}")

    problems = check_day(day_dir)
    target = "quarantine" if problems else "validated"
    dest = Path("data") / target / args.day

    if dest.exists():
        print(f"{args.day}: already in {target}, skipping")
        return

    # copy to .tmp first, then rename, so a half-copied day is never visible
    tmp = dest.with_name(args.day + ".tmp")
    if tmp.exists():
        shutil.rmtree(tmp)
    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copytree(day_dir, tmp)
    if problems:
        (tmp / "reason.txt").write_text("\n".join(problems) + "\n")
    tmp.rename(dest)

    print(f"{args.day}: {target}")
    for p in problems:
        print("  -", p)


if __name__ == "__main__":
    main()