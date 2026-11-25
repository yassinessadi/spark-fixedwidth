
import math
import os
from pathlib import Path

TARGET_SIZE_MB = 8096
OUTPUT_FILE = Path("fixedwidth_20cols_4gb.txt")
ENCODING = "ISO-8859-1"

# 20 columns, 168 bytes per record
RECORD_WIDTH = 168
LINE_WIDTH = RECORD_WIDTH + 1

TARGET_BYTES = TARGET_SIZE_MB * 1024 * 1024
TOTAL_RECORDS = math.ceil(TARGET_BYTES / LINE_WIDTH)

BATCH_SIZE = 10_000


def generate_record(i: int) -> str:
    year = 2025 + (i % 3)
    month = (i % 12) + 1
    day = (i % 28) + 1

    contract_date = f"{year:04d}{month:02d}{day:02d}"
    start_date = f"{year:04d}{month:02d}{day:02d}"

    end_year = year + 3
    end_date = f"{end_year:04d}{month:02d}{day:02d}"

    fields = [
        f"CTR{i:09d}"[-12:],
        f"{i % 999999999999999:015d}",
        f"{(i % 999999999999) / 100:014.2f}",
        contract_date,
        "A" if i % 2 == 0 else "I",
        f"{i % 99999:05d}",
        ["USD", "EUR", "MAD"][i % 3],
        f"PRD{i % 1000000000:09d}",
        f"{i % 9999999999999999:016d}",
        f"{(i % 99999999999999) / 100:016.2f}",
        f"{(i % 9999) / 100:07.2f}",
        f"{(i % 360) + 1:03d}",
        f"{(i % 9999999999) / 100:012.2f}",
        start_date,
        end_date,
        ["MA", "US", "FR", "GB"][i % 4],
        ["01", "02", "03", "04"][i % 4],
        f"{i % 101:03d}",
        "Y" if i % 2 == 0 else "N",
        f"REF{i:017d}",
    ]

    record = "".join(fields)

    if len(record) != RECORD_WIDTH:
        raise ValueError(
            f"Invalid record length: {len(record)} "
            f"instead of {RECORD_WIDTH}, row={i}"
        )

    return record


def main():
    print(f"Generating {TOTAL_RECORDS:,} records...")
    print(f"Target size: {TARGET_SIZE_MB} MiB")
    print(f"Record width: {RECORD_WIDTH} bytes")
    print(f"Line width: {LINE_WIDTH} bytes")

    with OUTPUT_FILE.open(
        "w",
        encoding=ENCODING,
        newline="\n",
        buffering=8 * 1024 * 1024,
    ) as f:

        for start in range(0, TOTAL_RECORDS, BATCH_SIZE):
            end = min(start + BATCH_SIZE, TOTAL_RECORDS)

            batch = "\n".join(
                generate_record(i)
                for i in range(start, end)
            )

            f.write(batch)
            f.write("\n")

            if start % 500_000 == 0:
                print(
                    f"Generated {end:,} / "
                    f"{TOTAL_RECORDS:,} records"
                )

    actual_size = os.path.getsize(OUTPUT_FILE)

    print("\nGeneration completed.")
    print(f"File: {OUTPUT_FILE.resolve()}")
    print(f"Records: {TOTAL_RECORDS:,}")
    print(f"Size: {actual_size / (1024 ** 3):.3f} GiB")
    print(f"Size: {actual_size:,} bytes")


if __name__ == "__main__":
    main()
