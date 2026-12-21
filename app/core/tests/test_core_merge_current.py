"""Pytest suite for merge_current.py.

Run with::

    pytest test_core_merge_current.py -v
"""

from __future__ import annotations

from app.core.merge_current import (
    build_new_row,
    column_short_key,
    format_merge_report,
    is_anomalous_price_change,
    merge_records_into_current,
    resolve_hidden_flag_change,
)
from app.core.models import ExcludedRecord, ProductRecord
from app.core.utils import REASON_DUPLICATE_ARTICLE

# A minimal but representative header, using the same "key : Label"
# shape as the real current.csv, restricted to the columns the merge
# logic actually reads/writes plus a couple of "untouched" ones to
# prove those survive round-trips unharmed.
HEADER = [
    "name : Название",
    "vendor : Производитель",
    "supplier : Поставщик",
    "image : Иллюстрация",
    "article : Артикул",
    "folder : Категория",
    "hidden : Скрыто",
    "amount : Количество",
    "amount_min : Мин. кол-во для заказа",
    "amount_multiplicity : Кратность добавления в заказ",
    "price : Цена",
    "currency : Валюта",
    "sef_url : ЧПУ",
]


def make_record(
    code: str,
    model: str = "Model",
    retail_price: float = 100.0,
    availability: str = "5",
    brand: str = "Brand",
    series: str = "Series",
    type_: str = "Type",
    category: str = "Category",
    folder: str = "Каталог кондиционеров,Сплит-системы",
) -> ProductRecord:
    return ProductRecord(
        code=code,
        model=model,
        availability=availability,
        retail_price=retail_price,
        dealer_price=retail_price / 2,
        series=series,
        brand=brand,
        type_=type_,
        category=category,
        folder=folder,
    )


def make_current_row(
    article: str,
    amount: str = "1",
    price: str = "50.00",
    hidden: str = "0",
    **extra: str,
) -> dict:
    row = {h: "" for h in HEADER}
    row["article : Артикул"] = article
    row["amount : Количество"] = amount
    row["price : Цена"] = price
    row["hidden : Скрыто"] = hidden
    row["name : Название"] = extra.get("name", f"Untouched name for {article}")
    row["image : Иллюстрация"] = extra.get("image", "https://example.com/old.png")
    return row


def make_excluded_record(
    code: str,
    model: str = "Model",
    reason: str = "Цена не определена или равна нулю (Розница)",
) -> ExcludedRecord:
    return ExcludedRecord(
        code=code,
        model=model,
        availability="0",
        retail_price=None,
        dealer_price=None,
        series="Series",
        brand="Brand",
        type_="Type",
        reason=reason,
    )


# --------------------------------------------------------------------------
# column_short_key
# --------------------------------------------------------------------------


class TestColumnShortKey:
    def test_extracts_key_before_colon(self) -> None:
        assert column_short_key("price : Цена") == "price"

    def test_strips_surrounding_whitespace(self) -> None:
        assert column_short_key("  article  :  Артикул  ") == "article"


# --------------------------------------------------------------------------
# build_new_row
# --------------------------------------------------------------------------


class TestBuildNewRow:
    def test_name_is_brand_series_model_joined_without_type(self) -> None:
        record = make_record("NC-1", model="M1", brand="Br", series="Se", type_="Ty")
        header_by_key = {h.split(":", 1)[0].strip(): h for h in HEADER}
        row = build_new_row(record, header_by_key, existing_sef_urls=set())
        assert row["name : Название"] == "Br Se M1"
        assert "Ty" not in row["name : Название"]

    def test_empty_series_is_skipped_in_name(self) -> None:
        record = make_record("NC-1", model="M1", brand="Br", series="", type_="Ty")
        header_by_key = {h.split(":", 1)[0].strip(): h for h in HEADER}
        row = build_new_row(record, header_by_key, existing_sef_urls=set())
        assert row["name : Название"] == "Br M1"

    def test_fixed_fields(self) -> None:
        record = make_record("NC-1")
        header_by_key = {h.split(":", 1)[0].strip(): h for h in HEADER}
        row = build_new_row(record, header_by_key, existing_sef_urls=set())
        assert row["supplier : Поставщик"] == "Русклимат-М"
        assert row["currency : Валюта"] == "BYN"
        assert row["amount_min : Мин. кол-во для заказа"] == "1"
        assert row["amount_multiplicity : Кратность добавления в заказ"] == "1"
        assert row["hidden : Скрыто"] == "0"

    def test_folder_uses_the_mapped_folder_not_the_raw_category(self) -> None:
        record = make_record(
            "NC-1",
            category="Полупромышленные системы Ballu On/Off Universal III",
            folder="Каталог кондиционеров,Полупромышленные кондиционеры",
        )
        header_by_key = {h.split(":", 1)[0].strip(): h for h in HEADER}
        row = build_new_row(record, header_by_key, existing_sef_urls=set())
        assert (
            row["folder : Категория"]
            == "Каталог кондиционеров,Полупромышленные кондиционеры"
        )

    def test_price_is_formatted_with_two_decimals(self) -> None:
        record = make_record("NC-1", retail_price=2990.0)
        header_by_key = {h.split(":", 1)[0].strip(): h for h in HEADER}
        row = build_new_row(record, header_by_key, existing_sef_urls=set())
        assert row["price : Цена"] == "2990.00"

    def test_non_numeric_availability_becomes_zero_amount(self) -> None:
        record = make_record("NC-1", availability="наличие уточняйте")
        header_by_key = {h.split(":", 1)[0].strip(): h for h in HEADER}
        row = build_new_row(record, header_by_key, existing_sef_urls=set())
        assert row["amount : Количество"] == "0.0"

    def test_sef_url_is_unique_among_existing(self) -> None:
        record = make_record("NC-1", brand="Foo", series="", type_="", model="Bar")
        header_by_key = {h.split(":", 1)[0].strip(): h for h in HEADER}
        existing = {"glavnaya-magazina/product/foo-bar"}
        row = build_new_row(record, header_by_key, existing_sef_urls=existing)
        assert row["sef_url : ЧПУ"] == "glavnaya-magazina/product/foo-bar-2"

    def test_zero_price_new_article_is_hidden(self) -> None:
        record = make_record("NC-1", retail_price=0.0)
        header_by_key = {h.split(":", 1)[0].strip(): h for h in HEADER}
        row = build_new_row(record, header_by_key, existing_sef_urls=set())
        assert row["hidden : Скрыто"] == "1"

    def test_nonzero_price_new_article_is_not_hidden(self) -> None:
        record = make_record("NC-1", retail_price=42.0)
        header_by_key = {h.split(":", 1)[0].strip(): h for h in HEADER}
        row = build_new_row(record, header_by_key, existing_sef_urls=set())
        assert row["hidden : Скрыто"] == "0"


# --------------------------------------------------------------------------
# merge_records_into_current
# --------------------------------------------------------------------------


class TestMergeRecordsIntoCurrent:
    def test_existing_article_only_gets_amount_and_price_updated(self) -> None:
        current_rows = [make_current_row("NC-1", amount="1", price="50.00")]
        record = make_record("NC-1", availability="7", retail_price=123.0)

        result = merge_records_into_current([record], HEADER, current_rows)

        assert result.updated_articles == ["NC-1"]
        assert result.added_articles == []
        row = result.rows[0]
        assert row["amount : Количество"] == "7.0"
        assert row["price : Цена"] == "123.00"
        # Untouched fields must survive exactly as they were.
        assert row["name : Название"] == "Untouched name for NC-1"
        assert row["image : Иллюстрация"] == "https://example.com/old.png"

    def test_unknown_article_is_added_as_new_row(self) -> None:
        record = make_record("NC-NEW", model="Fresh")
        result = merge_records_into_current([record], HEADER, [])

        assert result.added_articles == ["NC-NEW"]
        assert result.updated_articles == []
        assert len(result.rows) == 1
        assert result.rows[0]["article : Артикул"] == "NC-NEW"

    def test_article_missing_from_current_csv_stays_untouched(self) -> None:
        current_rows = [make_current_row("NC-OLD")]
        result = merge_records_into_current([], HEADER, current_rows)

        assert result.untouched_articles == ["NC-OLD"]
        assert result.rows == current_rows

    def test_mixed_batch_update_add_and_hide_together(self) -> None:
        current_rows = [
            make_current_row("NC-KEEP", amount="1", price="10.00"),
            make_current_row("NC-GONE"),
        ]
        records = [
            make_record("NC-KEEP", retail_price=11.0, availability="9"),  # update
            make_record("NC-BRAND-NEW", model="Fresh"),  # add
        ]

        result = merge_records_into_current(records, HEADER, current_rows)

        assert result.updated_articles == ["NC-KEEP"]
        assert result.added_articles == ["NC-BRAND-NEW"]
        assert result.untouched_articles == []
        assert result.hidden_absent_articles == ["NC-GONE"]
        assert len(result.rows) == 3


# --------------------------------------------------------------------------
# removal of articles whose row was dropped by this run's cleaning
# --------------------------------------------------------------------------


class TestRemovalOfExcludedArticles:
    def test_bare_code_match_is_removed(self) -> None:
        current_rows = [make_current_row("NC-1")]
        excluded = [make_excluded_record("NC-1")]

        result = merge_records_into_current([], HEADER, current_rows, excluded=excluded)

        assert result.removed_articles == [
            ("NC-1", "Цена не определена или равна нулю (Розница)")
        ]
        assert result.rows == []
        assert result.untouched_articles == []

    def test_removal_reason_matches_the_excluded_records_reason(self) -> None:
        current_rows = [make_current_row("NC-1")]
        excluded = [make_excluded_record("NC-1", reason="Дублирование модели")]

        result = merge_records_into_current([], HEADER, current_rows, excluded=excluded)

        assert result.removed_articles == [("NC-1", "Дублирование модели")]

    def test_a_duplicated_article_is_removed_from_current_csv(self) -> None:
        current_rows = [make_current_row("NC-1"), make_current_row("NC-2")]
        excluded = [
            make_excluded_record("NC-1", model="A", reason=REASON_DUPLICATE_ARTICLE),
            make_excluded_record("NC-1", model="B", reason=REASON_DUPLICATE_ARTICLE),
        ]

        result = merge_records_into_current(
            [make_record("NC-2")], HEADER, current_rows, excluded=excluded
        )

        assert result.removed_articles == [("NC-1", REASON_DUPLICATE_ARTICLE)]
        assert [row["article : Артикул"] for row in result.rows] == ["NC-2"]
        lines = format_merge_report(result)
        assert "Артикул NC-1 был исключен по причине Дубль артикула" in lines

    def test_old_suffixed_duplicates_are_hidden_as_absent_not_removed(self) -> None:
        # After the switch, "NC-1-D01" no longer exists in the supplier
        # data (the bare "NC-1" is dropped as a duplicate), so the
        # ordinary "gone from the supplier" rule hides it. Hiding only
        # happens when the supplier data kept something at all.
        current_rows = [
            make_current_row("NC-1", hidden="0"),
            make_current_row("NC-1-D01", hidden="0"),
            make_current_row("NC-2", hidden="0"),
        ]
        excluded = [
            make_excluded_record("NC-1", model="A", reason=REASON_DUPLICATE_ARTICLE),
            make_excluded_record("NC-1", model="B", reason=REASON_DUPLICATE_ARTICLE),
        ]

        result = merge_records_into_current(
            [make_record("NC-2")],
            HEADER,
            current_rows,
            excluded=excluded,
            absent_articles=set(),
        )

        assert result.removed_articles == [("NC-1", REASON_DUPLICATE_ARTICLE)]
        assert result.hidden_absent_articles == ["NC-1-D01"]
        hidden = {
            row["article : Артикул"]: row["hidden : Скрыто"] for row in result.rows
        }
        assert hidden == {"NC-1-D01": "1", "NC-2": "0"}
        assert result.absent_articles == {"NC-1-D01"}

    def test_a_still_kept_article_sharing_the_same_bare_code_is_not_removed(
        self,
    ) -> None:
        # A manually included article keeps one row while its extra row
        # is dropped as a duplicate. The kept record wins: the live row
        # must survive and be updated, not removed.
        current_rows = [make_current_row("NC-1", amount="5", price="100.00")]
        kept_record = make_record("NC-1", model="ModelKept", retail_price=100.0)
        excluded = [make_excluded_record("NC-1", model="ModelExcluded")]

        result = merge_records_into_current(
            [kept_record], HEADER, current_rows, excluded=excluded
        )

        assert result.removed_articles == []
        assert result.updated_articles == ["NC-1"]
        assert [r["article : Артикул"] for r in result.rows] == ["NC-1"]

    def test_unrelated_current_row_is_not_removed(self) -> None:
        current_rows = [make_current_row("NC-UNRELATED")]
        excluded = [make_excluded_record("NC-1")]

        result = merge_records_into_current([], HEADER, current_rows, excluded=excluded)

        assert result.removed_articles == []
        assert result.untouched_articles == ["NC-UNRELATED"]

    def test_no_excluded_records_means_no_removals(self) -> None:
        current_rows = [make_current_row("NC-1")]
        result = merge_records_into_current([], HEADER, current_rows)
        assert result.removed_articles == []
        assert result.untouched_articles == ["NC-1"]

    def test_removed_article_message_is_reported(self) -> None:
        current_rows = [make_current_row("NC-1")]
        excluded = [make_excluded_record("NC-1", reason="Дублирование модели")]

        result = merge_records_into_current([], HEADER, current_rows, excluded=excluded)
        lines = format_merge_report(result)

        assert "Артикул NC-1 был исключен по причине Дублирование модели" in lines


# --------------------------------------------------------------------------
# is_anomalous_price_change
# --------------------------------------------------------------------------


class TestResolveHiddenFlagChange:
    def test_new_price_zero_hides(self) -> None:
        assert resolve_hidden_flag_change(100.0, 0.0) == "1"

    def test_old_price_zero_new_price_nonzero_unhides(self) -> None:
        assert resolve_hidden_flag_change(0.0, 50.0) == "0"

    def test_neither_old_nor_new_is_zero_leaves_untouched(self) -> None:
        assert resolve_hidden_flag_change(100.0, 150.0) is None

    def test_old_price_unparseable_and_new_price_zero_still_hides(self) -> None:
        assert resolve_hidden_flag_change(None, 0.0) == "1"

    def test_old_price_unparseable_and_new_price_nonzero_leaves_untouched(self) -> None:
        # We don't know whether it was hidden for some unrelated
        # reason, so don't touch it just because the old price was
        # unreadable.
        assert resolve_hidden_flag_change(None, 50.0) is None

    def test_zero_to_zero_keeps_hiding(self) -> None:
        # new_price == 0 branch fires regardless of old_price.
        assert resolve_hidden_flag_change(0.0, 0.0) == "1"


class TestIsAnomalousPriceChange:
    def test_small_change_is_not_anomalous(self) -> None:
        assert is_anomalous_price_change(100.0, 110.0) is False

    def test_move_over_fifty_percent_up_is_anomalous(self) -> None:
        assert is_anomalous_price_change(100.0, 151.0) is True

    def test_move_over_fifty_percent_down_is_anomalous(self) -> None:
        assert is_anomalous_price_change(100.0, 49.0) is True

    def test_exactly_fifty_percent_is_not_anomalous(self) -> None:
        # Strictly greater than 50%, not "50% or more".
        assert is_anomalous_price_change(100.0, 150.0) is False

    def test_unparseable_old_price_is_anomalous(self) -> None:
        assert is_anomalous_price_change(None, 100.0) is True

    def test_zero_old_price_is_anomalous(self) -> None:
        assert is_anomalous_price_change(0.0, 10.0) is True


# --------------------------------------------------------------------------
# price/amount change tracking on the MergeResult
# --------------------------------------------------------------------------


class TestChangeTracking:
    def test_price_change_is_recorded(self) -> None:
        current_rows = [make_current_row("NC-1", amount="5", price="100.00")]
        record = make_record("NC-1", availability="5", retail_price=120.0)
        result = merge_records_into_current([record], HEADER, current_rows)
        assert result.price_changes == [("NC-1", 100.0, 120.0)]

    def test_unchanged_price_is_not_recorded(self) -> None:
        current_rows = [make_current_row("NC-1", amount="5", price="100.00")]
        record = make_record("NC-1", availability="5", retail_price=100.0)
        result = merge_records_into_current([record], HEADER, current_rows)
        assert result.price_changes == []

    def test_amount_change_is_recorded(self) -> None:
        current_rows = [make_current_row("NC-1", amount="5", price="100.00")]
        record = make_record("NC-1", availability="9", retail_price=100.0)
        result = merge_records_into_current([record], HEADER, current_rows)
        assert result.amount_changes == [("NC-1", 5.0, 9.0)]

    def test_anomalous_price_change_is_flagged(self) -> None:
        current_rows = [make_current_row("NC-1", amount="5", price="100.00")]
        record = make_record("NC-1", availability="5", retail_price=300.0)
        result = merge_records_into_current([record], HEADER, current_rows)
        assert result.anomalous_price_articles == ["NC-1"]

    def test_moderate_price_change_is_not_flagged(self) -> None:
        current_rows = [make_current_row("NC-1", amount="5", price="100.00")]
        record = make_record("NC-1", availability="5", retail_price=110.0)
        result = merge_records_into_current([record], HEADER, current_rows)
        assert result.anomalous_price_articles == []

    def test_price_dropping_to_zero_hides_and_is_recorded(self) -> None:
        current_rows = [make_current_row("NC-1", price="100.00", hidden="0")]
        record = make_record("NC-1", retail_price=0.0)
        result = merge_records_into_current([record], HEADER, current_rows)
        assert result.hidden_changes == [("NC-1", "0", "1")]
        assert result.rows[0]["hidden : Скрыто"] == "1"

    def test_price_leaving_zero_unhides_and_is_recorded(self) -> None:
        current_rows = [make_current_row("NC-1", price="0.00", hidden="1")]
        record = make_record("NC-1", retail_price=75.0)
        result = merge_records_into_current([record], HEADER, current_rows)
        assert result.hidden_changes == [("NC-1", "1", "0")]
        assert result.rows[0]["hidden : Скрыто"] == "0"

    def test_price_change_between_nonzero_values_leaves_hidden_untouched(self) -> None:
        current_rows = [make_current_row("NC-1", price="100.00", hidden="1")]
        # hidden=1 here for some unrelated manual reason; price just
        # moves between two non-zero values and must not un-hide it.
        record = make_record("NC-1", retail_price=120.0)
        result = merge_records_into_current([record], HEADER, current_rows)
        assert result.hidden_changes == []
        assert result.rows[0]["hidden : Скрыто"] == "1"

    def test_price_already_zero_staying_zero_does_not_re_record(self) -> None:
        current_rows = [make_current_row("NC-1", price="0.00", hidden="1")]
        record = make_record("NC-1", retail_price=0.0)
        result = merge_records_into_current([record], HEADER, current_rows)
        # hidden was already "1" -> no actual change to report.
        assert result.hidden_changes == []
        assert result.rows[0]["hidden : Скрыто"] == "1"

    def test_zero_price_no_longer_excludes_the_row(self) -> None:
        # The old behaviour dropped the row entirely; now it must
        # survive the merge (just hidden).
        current_rows = [make_current_row("NC-1", price="100.00")]
        record = make_record("NC-1", retail_price=0.0)
        result = merge_records_into_current([record], HEADER, current_rows)
        assert result.updated_articles == ["NC-1"]
        assert result.removed_articles == []
        assert len(result.rows) == 1

    def test_brand_new_articles_produce_no_change_entries(self) -> None:
        record = make_record("NC-NEW", model="Fresh")
        result = merge_records_into_current([record], HEADER, [])
        assert result.price_changes == []
        assert result.amount_changes == []
        assert result.anomalous_price_articles == []


# --------------------------------------------------------------------------
# format_merge_report
# --------------------------------------------------------------------------


class TestFormatMergeReport:
    def test_price_change_message(self) -> None:
        current_rows = [make_current_row("NC-1", amount="5", price="100.00")]
        record = make_record("NC-1", availability="5", retail_price=120.0)
        result = merge_records_into_current([record], HEADER, current_rows)
        lines = format_merge_report(result)
        assert "Артикул NC-1, цена изменилась с 100.00 на 120.00" in lines

    def test_amount_change_message(self) -> None:
        current_rows = [make_current_row("NC-1", amount="5", price="100.00")]
        record = make_record("NC-1", availability="9", retail_price=100.0)
        result = merge_records_into_current([record], HEADER, current_rows)
        lines = format_merge_report(result)
        assert "Артикул NC-1, количество изменилось с 5 на 9" in lines

    def test_anomaly_warning_follows_its_price_line(self) -> None:
        current_rows = [make_current_row("NC-1", amount="5", price="100.00")]
        record = make_record("NC-1", availability="5", retail_price=1000.0)
        result = merge_records_into_current([record], HEADER, current_rows)
        lines = format_merge_report(result)
        price_idx = lines.index("Артикул NC-1, цена изменилась с 100.00 на 1000.00")
        assert (
            lines[price_idx + 1]
            == "\nВНИМАНИЕ!!!! NC-1, аномальное изменение цены!!!\n"
        )

    def test_new_articles_are_listed_on_one_line(self) -> None:
        records = [make_record("NC-A", model="A"), make_record("NC-B", model="B")]
        result = merge_records_into_current(records, HEADER, [])
        lines = format_merge_report(result)
        assert "Были добавлены новые артикулы: \nNC-A\nNC-B" in lines

    def test_hidden_message_follows_its_price_line_on_hide(self) -> None:
        current_rows = [make_current_row("NC-1", price="100.00", hidden="0")]
        record = make_record("NC-1", retail_price=0.0)
        result = merge_records_into_current([record], HEADER, current_rows)
        lines = format_merge_report(result)
        price_idx = lines.index("Артикул NC-1, цена изменилась с 100.00 на 0.00")
        # A drop to 0 is always a >50% move too, so the anomaly
        # warning is expected right after the price line, and the
        # hidden message right after that.
        assert (
            lines[price_idx + 1]
            == "\nВНИМАНИЕ!!!! NC-1, аномальное изменение цены!!!\n"
        )
        assert lines[price_idx + 2] == "Артикул NC-1, товар скрыт (цена = 0)"

    def test_hidden_message_follows_its_price_line_on_unhide(self) -> None:
        current_rows = [make_current_row("NC-1", price="0.00", hidden="1")]
        record = make_record("NC-1", retail_price=75.0)
        result = merge_records_into_current([record], HEADER, current_rows)
        lines = format_merge_report(result)
        price_idx = lines.index("Артикул NC-1, цена изменилась с 0.00 на 75.00")
        # A rise from 0 is always a >50% move too (no usable baseline).
        assert (
            lines[price_idx + 1]
            == "\nВНИМАНИЕ!!!! NC-1, аномальное изменение цены!!!\n"
        )
        assert (
            lines[price_idx + 2]
            == "Артикул NC-1, товар возвращён в продажу (цена больше не равна 0)"
        )

    def test_no_hidden_message_when_hidden_flag_untouched(self) -> None:
        current_rows = [make_current_row("NC-1", price="100.00", hidden="0")]
        record = make_record("NC-1", retail_price=120.0)
        result = merge_records_into_current([record], HEADER, current_rows)
        lines = format_merge_report(result)
        assert not any(
            "скрыт" in line or "возвращён в продажу" in line for line in lines
        )

    def test_no_changes_produces_no_lines(self) -> None:
        current_rows = [make_current_row("NC-1", amount="5", price="100.00")]
        record = make_record("NC-1", availability="5", retail_price=100.0)
        result = merge_records_into_current([record], HEADER, current_rows)
        assert format_merge_report(result) == []

    def test_unparseable_old_price_shown_as_placeholder(self) -> None:
        current_rows = [make_current_row("NC-1", amount="5", price="уточняйте")]
        record = make_record("NC-1", availability="5", retail_price=100.0)
        result = merge_records_into_current([record], HEADER, current_rows)
        lines = format_merge_report(result)
        assert "Артикул NC-1, цена изменилась с не указана на 100.00" in lines
