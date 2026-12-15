"""4D tables excluded from Parquet extraction."""

TABLES_TO_SKIP = {
    "Acc_User_Passwords",  # ODBC error 08004 - Server rejected connection
    "Background Images",
    "Country Masterfile",
    "Master_File_Images",
    "Profile PDF Documents",
    "Reports",
    "User Signatures",
    "Acc_Cashed_Cheque_Allocations",
    "Acc_Cashed_Cheques",
    "Acc_Cheque_Payments",


}
