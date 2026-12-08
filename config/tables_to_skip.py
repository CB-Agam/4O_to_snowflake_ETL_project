"""4D tables excluded from Parquet extraction."""

TABLES_TO_SKIP = {
    "Acc_User_Passwords",  # ODBC error 08004 - Server rejected connection
    "Application",
    "Acc_Cashed_Cheque_Allocations",
    "Acc_Cashed_Cheques",
    "Account Joint Holders",
    "Account Reward Points",
    # "Transaction",
}
