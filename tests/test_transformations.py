from scripts.generate_batches import (
    build_batch_1_customers,
    build_batch_1_orders,
    build_batch_1_products,
)


def test_batch_1_customers_have_unique_ids() -> None:
    customers = build_batch_1_customers(25)

    assert len(customers) == 25
    assert len({customer["customer_id"] for customer in customers}) == 25
    assert all(customer["loyalty_tier"] for customer in customers)


def test_batch_1_products_have_valid_prices() -> None:
    products = build_batch_1_products(20)

    assert len(products) == 20
    assert len({product["product_id"] for product in products}) == 20
    assert all(product["unit_price"] > 0 for product in products)


def test_batch_1_orders_reference_known_entities() -> None:
    customers = build_batch_1_customers(10)
    products = build_batch_1_products(10)
    orders = build_batch_1_orders(customers, products, 50)

    customer_ids = {customer["customer_id"] for customer in customers}
    product_ids = {product["product_id"] for product in products}

    assert len(orders) == 50
    assert all(order["customer_id"] in customer_ids for order in orders)
    assert all(order["product_id"] in product_ids for order in orders)
