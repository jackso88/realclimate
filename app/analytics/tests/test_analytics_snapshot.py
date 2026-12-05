"""Tests for turning the processed catalogue CSV into snapshot chunks."""

import codecs
import csv
import io
from datetime import datetime, timezone
from decimal import Decimal

import pytest
from realclimate_contracts.db import MAX_PRODUCTS_PER_CHUNK, CatalogProduct

from app.analytics.snapshot import CHUNK_SIZE, build_chunks, parse_catalogue_csv

HEADER = [
    "name : Название",
    "vendor : Производитель",
    "article : Артикул",
    "folder : Папка",
    "hidden : Скрыто",
    "amount : Количество",
    "price : Цена",
]
NOW = datetime(2026, 12, 3, 9, 30, tzinfo=timezone.utc)


def make_csv(*rows, header=HEADER, bom=True) -> bytes:
    """Build a CMS-style semicolon separated catalogue CSV."""
    buffer = io.StringIO()
    writer = csv.writer(buffer, delimiter=";", lineterminator="\n")
    writer.writerow(header)
    writer.writerows(rows)
    content = buffer.getvalue().encode("utf-8")
    return codecs.BOM_UTF8 + content if bom else content


def row(article="NC-1", price="100.00", amount="5.0", hidden="0"):
    return ("Сплит", "Electrolux", article, "Каталог,Сплит", hidden, amount, price)


def test_a_row_becomes_a_product_with_every_attribute():
    (product,) = parse_catalogue_csv(make_csv(row("NC-1", "1299.90", "5.0")))

    assert product == CatalogProduct(
        article="NC-1",
        name="Сплит",
        brand="Electrolux",
        category="Каталог,Сплит",
        price=Decimal("1299.90"),
        amount=Decimal("5.000"),
        hidden=False,
    )


def test_the_hidden_flag_is_read_from_the_cell():
    products = parse_catalogue_csv(make_csv(row("A", hidden="1"), row("B", hidden="0")))

    assert [product.hidden for product in products] == [True, False]


def test_a_csv_without_a_byte_order_mark_is_accepted():
    (product,) = parse_catalogue_csv(make_csv(row("NC-1"), bom=False))

    assert product.article == "NC-1"


def test_columns_are_found_by_key_whatever_their_caption_or_order():
    header = ["price : Price", "article : Code"]
    content = make_csv(("12.5", "NC-9"), header=header)

    (product,) = parse_catalogue_csv(content)

    assert product.article == "NC-9"
    assert product.price == Decimal("12.50")
    assert (product.name, product.brand, product.category) == ("", "", "")
    assert product.amount is None


def test_a_csv_without_an_article_column_is_rejected():
    content = make_csv(("1",), header=["price : Цена"])

    with pytest.raises(ValueError, match="article column"):
        parse_catalogue_csv(content)


def test_rows_without_an_article_are_skipped():
    products = parse_catalogue_csv(make_csv(row(""), row("   "), row("NC-1")))

    assert [product.article for product in products] == ["NC-1"]


def test_a_repeated_article_keeps_its_last_row_and_first_position():
    content = make_csv(row("A", price="1"), row("B"), row("A", price="2"))

    products = parse_catalogue_csv(content)

    assert [product.article for product in products] == ["A", "B"]
    assert products[0].price == Decimal("2.00")


@pytest.mark.parametrize("cell", ["", "   ", "abc", "-5", "NaN", "Infinity"])
def test_unusable_numbers_become_none(cell):
    (product,) = parse_catalogue_csv(make_csv(row(price=cell, amount=cell)))

    assert product.price is None
    assert product.amount is None


def test_a_decimal_comma_is_understood_and_numbers_are_rounded_half_up():
    content = make_csv(row("A", price="12,5", amount="1.0005"), row("B", price="1.005"))

    first, second = parse_catalogue_csv(content)

    assert first.price == Decimal("12.50")
    assert first.amount == Decimal("1.001")
    assert second.price == Decimal("1.01")


def test_a_row_that_cannot_form_a_product_is_skipped():
    huge = "1" + "0" * 20

    products = parse_catalogue_csv(make_csv(row("BAD", price=huge), row("OK")))

    assert [product.article for product in products] == ["OK"]


def test_a_csv_with_only_a_header_has_no_products():
    assert parse_catalogue_csv(make_csv()) == []


def test_a_short_row_is_read_with_empty_missing_cells():
    content = codecs.BOM_UTF8 + "article : Артикул;price : Цена\nNC-1\n".encode()

    (product,) = parse_catalogue_csv(content)

    assert product.article == "NC-1"
    assert product.price is None


def products_numbered(count):
    return [CatalogProduct(article=f"NC-{number}") for number in range(count)]


def test_the_chunk_size_respects_the_contract_limit():
    assert 0 < CHUNK_SIZE <= MAX_PRODUCTS_PER_CHUNK


def test_a_snapshot_is_split_into_ordered_chunks():
    products = products_numbered(2 * CHUNK_SIZE + 3)

    chunks = build_chunks("run-1", NOW, products)

    assert [len(chunk.products) for chunk in chunks] == [CHUNK_SIZE, CHUNK_SIZE, 3]
    assert [chunk.chunk_index for chunk in chunks] == [0, 1, 2]
    assert {chunk.chunk_count for chunk in chunks} == {3}
    assert {chunk.run_id for chunk in chunks} == {"run-1"}
    assert {chunk.observed_at for chunk in chunks} == {NOW}
    flattened = [product for chunk in chunks for product in chunk.products]
    assert flattened == products


def test_an_exact_multiple_of_the_chunk_size_has_no_empty_tail():
    chunks = build_chunks("run-1", NOW, products_numbered(2 * CHUNK_SIZE))

    assert [len(chunk.products) for chunk in chunks] == [CHUNK_SIZE, CHUNK_SIZE]


def test_a_small_snapshot_is_a_single_chunk():
    (chunk,) = build_chunks("run-1", NOW, products_numbered(2))

    assert (chunk.chunk_index, chunk.chunk_count) == (0, 1)


def test_an_empty_snapshot_has_no_chunks():
    assert build_chunks("run-1", NOW, []) == []
