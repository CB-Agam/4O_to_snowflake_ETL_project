
import pyodbc
import faulthandler
import sys
import time

faulthandler.enable()

# Disable ODBC connection pooling for this test
pyodbc.pooling = False

print("Python:", sys.executable)
print("pyodbc:", pyodbc.version)
print("Connecting to 4D...")

connection = pyodbc.connect(
    "DSN=4DDatabase;",
    timeout=30
)

print("Connected successfully")

cursor = connection.cursor()

print("Executing test query...")

cursor.execute("SELECT * FROM ACCOUNTS")

print("Fetching records...")

count = 0

while True:
    rows = cursor.fetchmany(100000)

    if not rows:
        break

    count += len(rows)

    print(f"Fetched: {count}", flush=True)

    time.sleep(0.1)

print("Test completed:", count)

cursor.close()
connection.close()
