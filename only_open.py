import pandas as pd
import aiohttp
import asyncio
import time
from aiohttp import ClientSession, ClientTimeout
from asyncio import Semaphore

# === CONFIG ===
INPUT_FILE = "checkpoint_books.csv"   # file enriched by Google API
OUTPUT_FILE = "AU_Library_Books_Final.csv"
CHECKPOINT_FILE = "checkpoint_openlib.csv"
CONCURRENCY_LIMIT = 50
CHECKPOINT_INTERVAL = 10000
OPEN_LIBRARY_API = "https://openlibrary.org/api/books?bibkeys=ISBN:{}&jscmd=data&format=json"

# === OPEN LIBRARY ===
async def fetch_openlibrary(session: ClientSession, isbn: str):
    url = OPEN_LIBRARY_API.format(isbn)
    try:
        async with session.get(url, timeout=ClientTimeout(total=15)) as resp:
            if resp.status == 200:
                data = await resp.json()
                if f"ISBN:{isbn}" in data:
                    book = data[f"ISBN:{isbn}"]
                    return {
                        "description": book.get("notes"),
                        "cover_image_url": book.get("cover", {}).get("medium"),
                        "genre": ", ".join(
                            [s["name"] if isinstance(s, dict) else str(s) for s in book.get("subjects", [])]
                        ) if "subjects" in book else None,
                        "rating": None  # Open Library has no ratings
                    }
    except Exception as e:
        print(f"⚠️ OpenLibrary fetch error for {isbn}: {e}")
    return None

# === PROCESS BATCH ===
async def process_books(df: pd.DataFrame, start_idx: int, end_idx: int):
    semaphore = Semaphore(CONCURRENCY_LIMIT)
    async with aiohttp.ClientSession() as session:
        tasks = []
        for i in range(start_idx, end_idx):
            if i >= len(df):
                break
            row = df.iloc[i]
            isbn = row.get("isbn")

            # Skip if ISBN missing
            if pd.isna(isbn) or isbn in ["", "nan", None]:
                continue

            # Only fetch if something is missing
            if pd.isna(row.get("description")) or pd.isna(row.get("cover_image_url")) \
               or pd.isna(row.get("genre")) or pd.isna(row.get("rating")):
                tasks.append((i, asyncio.create_task(fetch_openlibrary(session, isbn))))

        results = []
        for i, task in tasks:
            result = await task
            results.append((i, result))

        # Update dataframe
        for i, result in results:
            if result:
                for key, value in result.items():
                    if value and (pd.isna(df.at[i, key]) or df.at[i, key] in ["", "nan", None]):
                        df.at[i, key] = value
        return df

# === MAIN ===
def enrich_with_openlibrary():
    df = pd.read_csv(INPUT_FILE, dtype=str)
    print(f"📚 Loaded {len(df)} rows from {INPUT_FILE}")

    # Ensure required columns exist
    for col in ["description", "cover_image_url", "genre", "rating"]:
        if col not in df.columns:
            df[col] = None

    start_time = time.time()

    # Process in chunks
    for start_idx in range(0, len(df), CHECKPOINT_INTERVAL):
        end_idx = min(start_idx + CHECKPOINT_INTERVAL, len(df))
        print(f"\n🔄 Processing rows {start_idx} → {end_idx-1}")

        df = asyncio.run(process_books(df, start_idx, end_idx))

        # Save checkpoint
        df.to_csv(CHECKPOINT_FILE, index=False, quoting=1)
        print(f"💾 Checkpoint saved at row {end_idx}")

    # Save final output
    df.to_csv(OUTPUT_FILE, index=False, quoting=1)

    runtime = time.time() - start_time
    print(f"\n✅ Final file saved: {OUTPUT_FILE}")
    print(f"⏱️ Total runtime: {runtime/60:.2f} minutes")

if __name__ == "__main__":
    enrich_with_openlibrary()