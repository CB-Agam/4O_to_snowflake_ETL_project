import unittest

from config.transaction_columns import (
    TRANSACTION_COLUMNS,
    filter_transaction_mapping_rows,
)


class TransactionColumnFilterTests(unittest.TestCase):
    def test_transaction_mapping_keeps_only_allowlisted_columns_in_list_order(self):
        source_rows = [
            {"source_column": name.upper().replace(" ", "_")}
            for name in TRANSACTION_COLUMNS
        ]
        source_rows.append({"source_column": "UNLISTED_COLUMN"})

        selected = filter_transaction_mapping_rows("Transaction", source_rows)

        self.assertEqual(len(selected), len(TRANSACTION_COLUMNS))
        self.assertEqual(
            [row["source_column"] for row in selected],
            [name.upper().replace(" ", "_") for name in TRANSACTION_COLUMNS],
        )

    def test_other_tables_keep_all_mapping_rows(self):
        source_rows = [{"source_column": "ID"}, {"source_column": "UNLISTED_COLUMN"}]

        selected = filter_transaction_mapping_rows("Accounts", source_rows)

        self.assertEqual(selected, source_rows)

    def test_missing_allowlisted_column_is_an_error(self):
        with self.assertRaisesRegex(ValueError, "missing from the 4D source"):
            filter_transaction_mapping_rows(
                "Transaction",
                [{"source_column": TRANSACTION_COLUMNS[0]}],
            )


if __name__ == "__main__":
    unittest.main()
