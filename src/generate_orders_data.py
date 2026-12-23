"""
Generate the Day 1 and Day 2 e-commerce order files.

Run this code in a Databricks Python notebook to write the files to
the Unity Catalog landing volume.
"""

import csv
import random
from datetime import date, timedelta


LANDING_PATH = "/Volumes/workspace/ecommerce_bronze/landing_files"

COLUMNS = [
    "order_id",
    "customer_id",
    "customer_name",
    "city",
    "product",
    "category",
    "quantity",
    "unit_price",
    "discount_percent",
    "payment_method",
    "order_status",
    "order_date",
]

PRODUCTS = [
    ("Laptop", "Electronics", 55000),
    ("Mobile", "Electronics", 25000),
    ("Headphones", "Electronics", 3000),
    ("Shoes", "Fashion", 2500),
    ("T-Shirt", "Fashion", 999),
    ("Watch", "Fashion", 4999),
    ("Sofa", "Furniture", 35000),
    ("Chair", "Furniture", 7000),
    ("Table", "Furniture", 12000),
    ("Rice", "Grocery", 1200),
    ("Oil", "Grocery", 180),
    ("Milk", "Grocery", 60),
]

PAYMENT_METHODS = [
    "UPI",
    "Card",
    "Cash on Delivery",
    "Net Banking",
]
DISCOUNTS = [0, 5, 10, 15, 20]


def generate_day1_file():
    """Create 20,000 orders, 100 duplicates, and controlled bad data."""
    random.seed(42)
    file_path = f"{LANDING_PATH}/orders_day1.csv"

    customers = [
        (101, "Hemanth", "Hyderabad"),
        (102, "Ravi", "Bangalore"),
        (103, "Priya", "Chennai"),
        (104, "Sneha", "Mumbai"),
        (105, "Anil", "Delhi"),
        (106, "Meena", "Pune"),
        (107, "Kiran", "Hyderabad"),
        (108, "Divya", "Bangalore"),
        (109, "Arjun", "Chennai"),
        (110, "Kavya", "Mumbai"),
    ]

    order_statuses = (
        ["Completed"] * 85
        + ["Cancelled"] * 8
        + ["Returned"] * 7
    )
    rows = []
    start_date = date(2026, 1, 1)

    for order_id in range(1, 20001):
        customer_id, customer_name, city = random.choice(customers)
        product, category, unit_price = random.choice(PRODUCTS)
        quantity = random.randint(1, 5)
        discount_percent = random.choice(DISCOUNTS)
        payment_method = random.choice(PAYMENT_METHODS)
        order_status = random.choice(order_statuses)
        order_date = start_date + timedelta(
            days=random.randint(0, 179)
        )

        if order_id % 1000 == 0:
            city = ""
        if order_id % 1500 == 0:
            customer_name = ""
        if order_id % 2000 == 0:
            quantity = 0
        if order_id % 2500 == 0:
            unit_price = ""

        rows.append([
            order_id,
            customer_id,
            customer_name,
            city,
            product,
            category,
            quantity,
            unit_price,
            discount_percent,
            payment_method,
            order_status,
            order_date.isoformat(),
        ])

    rows.extend(rows[:100])

    with open(file_path, "w", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(COLUMNS)
        writer.writerows(rows)

    print("Orders file created:", file_path)
    print("Total rows written:", len(rows))


def generate_day2_file():
    """Create 1,000 clean incremental orders for Auto Loader testing."""
    random.seed(123)
    output_path = f"{LANDING_PATH}/orders_day2.csv"

    customers = [
        (101, "Hemanth", "Hyderabad"),
        (102, "Ravi", "Bangalore"),
        (103, "Priya", "Chennai"),
        (104, "Anil", "Pune"),
        (105, "Sneha", "Mumbai"),
        (106, "Kiran", "Delhi"),
        (107, "Meena", "Hyderabad"),
        (108, "Arjun", "Bangalore"),
        (109, "Divya", "Chennai"),
        (110, "Vijay", "Pune"),
    ]

    order_statuses = ["Completed", "Cancelled", "Returned"]
    status_weights = [85, 8, 7]
    start_date = date(2026, 7, 1)

    with open(output_path, "w", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(COLUMNS)

        for order_id in range(20001, 21001):
            customer_id, customer_name, city = random.choice(
                customers
            )
            product, category, unit_price = random.choice(PRODUCTS)

            writer.writerow([
                order_id,
                customer_id,
                customer_name,
                city,
                product,
                category,
                random.randint(1, 5),
                unit_price,
                random.choice(DISCOUNTS),
                random.choice(PAYMENT_METHODS),
                random.choices(
                    order_statuses,
                    weights=status_weights,
                )[0],
                start_date + timedelta(days=random.randint(0, 29)),
            ])

    print("Orders file created:", output_path)
    print("Total rows written: 1000")
    print("Order IDs: 20001 to 21000")


if __name__ == "__main__":
    generate_day1_file()
    generate_day2_file()
