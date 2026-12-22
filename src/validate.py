import argparse
import csv
import shutil
from datetime import datetime
from pathlib import Path

DATE_FORMAT = "%Y-%m-%d %H:%M:%S"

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

# required = must not be empty
# dates = must be yyyy-mm-dd hh:mm:ss when they have a value
# (an empty date is fine unless the column is also in required)
RULES = {
    "orders.csv": {
        "required": ["order_id", "customer_id", "order_status",
                     "order_purchase_timestamp",
                     "order_estimated_delivery_date"],
        "dates": ["order_purchase_timestamp", "order_approved_at",
                  "order_delivered_carrier_date",
                  "order_delivered_customer_date",
                  "order_estimated_delivery_date"],
    },
    "order_items.csv": {
        "required": ["order_id", "order_item_id", "product_id", "seller_id",
                     "shipping_limit_date"],
        "dates": ["shipping_limit_date"],
    },
    "order_payments.csv": {
        "required": ["order_id", "payment_sequential", "payment_type"],
        "dates": [],
    },
    "order_reviews.csv": {
        "required": ["review_id", "order_id", "review_creation_date",
                     "review_answer_timestamp"],
        "dates": ["review_creation_date", "review_answer_timestamp"],
    },
}

# columns that together identify one row, inside one day
KEYS = {
    "orders.csv": ["order_id"],
    "order_items.csv": ["order_id", "order_item_id"],
    "order_payments.csv": ["order_id", "payment_sequential"],
    "order_reviews.csv": ["order_id", "review_id"],
}


def check_day(day_dir):
    """File level: return a list of problems. Empty list means the day is fine."""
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


def is_valid_date(value):
    try:
        datetime.strptime(value, DATE_FORMAT)
        return True
    except ValueError:
        return False


def check_row(row, rule):
    """Row level: return a list of reasons. Empty list means the row is fine."""
    reasons = []
    for col in rule["required"]:
        if (row.get(col) or "").strip() == "":
            reasons.append(f"{col} is empty")
    for col in rule["dates"]:
        value = (row.get(col) or "").strip()
        if value != "" and not is_valid_date(value):
            reasons.append(f"{col} has wrong format")
    return reasons


def split_file(src, rule, key_cols, ok_path, bad_path):
    """Write good rows to ok_path, bad rows to bad_path. Return the counts."""
    good = bad = 0
    bad_file = None
    bad_writer = None
    seen = set()  # keys of the good rows we already kept in this file
    with open(src, newline="", encoding="utf-8") as f_in, \
         open(ok_path, "w", newline="", encoding="utf-8") as f_ok:
        reader = csv.DictReader(f_in)
        fields = reader.fieldnames
        ok_writer = csv.DictWriter(f_ok, fieldnames=fields,
                                   extrasaction="ignore")
        ok_writer.writeheader()
        for row in reader:
            reasons = check_row(row, rule)
            if not reasons:
                # key columns are not empty here (the required check passed)
                key = tuple(row[c].strip() for c in key_cols)
                if key in seen:
                    reasons.append("duplicate key (" + ", ".join(key_cols) + ")")
                else:
                    seen.add(key)
            if reasons:
                if bad_writer is None:
                    # the rejected file is only created if there is a bad row
                    bad_file = open(bad_path, "w", newline="",
                                    encoding="utf-8")
                    bad_writer = csv.DictWriter(
                        bad_file, fieldnames=fields + ["reject_reason"],
                        extrasaction="ignore")
                    bad_writer.writeheader()
                row["reject_reason"] = "; ".join(reasons)
                bad_writer.writerow(row)
                bad += 1
            else:
                ok_writer.writerow(row)
                good += 1
    if bad_file:
        bad_file.close()
    return good, bad


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--day", required=True, help="yyyy-mm-dd")
    args = parser.parse_args()
    day = args.day

    day_dir = Path("data/landing") / day
    if not day_dir.exists():
        raise SystemExit(f"No folder {day_dir}")

    validated = Path("data/validated") / day
    quarantine = Path("data/quarantine") / day
    problems = check_day(day_dir)

    # whole day is bad: copy it to quarantine with a reason.txt
    if problems:
        if quarantine.exists():
            print(f"{day}: already in quarantine, skipping")
            raise SystemExit(99)
        tmp = quarantine.with_name(day + ".tmp")
        if tmp.exists():
            shutil.rmtree(tmp)
        quarantine.parent.mkdir(parents=True, exist_ok=True)
        shutil.copytree(day_dir, tmp)
        (tmp / "reason.txt").write_text("\n".join(problems) + "\n")
        tmp.rename(quarantine)
        print(f"{day}: quarantine (whole day)")
        for p in problems:
            print("  -", p)
        raise SystemExit(99)

    if validated.exists():
        print(f"{day}: already validated, skipping")
        return

    # day is fine at file level: check the rows
    tmp_ok = validated.with_name(day + ".tmp")
    tmp_bad = quarantine.with_name(day + ".tmp")
    for tmp in (tmp_ok, tmp_bad):
        if tmp.exists():
            shutil.rmtree(tmp)
        tmp.parent.mkdir(parents=True, exist_ok=True)
    tmp_ok.mkdir()
    tmp_bad.mkdir()

    total_bad = 0
    for name, rule in RULES.items():
        table = name.replace(".csv", "")
        good, bad = split_file(day_dir / name, rule, KEYS[name],
                               tmp_ok / name,
                               tmp_bad / f"rejected_{table}.csv")
        total_bad += bad
        print(f"  {name}: {good} good, {bad} rejected")

    tmp_ok.rename(validated)
    if total_bad > 0:
        # a fixed day may have an old quarantine folder from an earlier run
        if quarantine.exists():
            shutil.rmtree(quarantine)
        tmp_bad.rename(quarantine)
    else:
        shutil.rmtree(tmp_bad)
    print(f"{day}: validated ({total_bad} rejected rows)")


if __name__ == "__main__":
    main()